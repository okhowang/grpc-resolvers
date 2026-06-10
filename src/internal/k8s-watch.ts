import * as k8s from '@kubernetes/client-node';
import shuffle from 'lodash.shuffle';
import { makeLogger } from './logging.js';

const logger = makeLogger('k8s-watch');

export type K8SListener = () => void;

let watchRequest: AbortController | undefined;
let starting = false;
let backoffTimer: NodeJS.Timeout | undefined;
const listenersByServiceName = new Map<string, Set<K8SListener>>();
const endpointsByEndpointName = new Map<string, Endpoint>();
const grpcEndpointByServiceName = new Map<string, GrpcEndpoint[]>();

// Cached instances reused across startWatch() calls to avoid creating new
// https.Agent (and therefore new sockets) on every watch reconnection.
// Previously, each startWatch() call created fresh KubeConfig, DiscoveryV1Api,
// and Watch instances, each producing a new https.Agent via KubeConfig.createAgent().
// Since the old agents were never destroyed, their sockets leaked file descriptors.
let kc: k8s.KubeConfig | undefined;
let discoveryApi: k8s.DiscoveryV1Api | undefined;
let watchInstance: k8s.Watch | undefined;
let watchNamespace: string | undefined;

type EndpointPort = { portName: string; port: number };

type Endpoint = {
  endpointName: string;
  serviceName: string;
  hosts: string[];
  ports: EndpointPort[];
};

type GrpcAddress = {
  host: string;
  portName: string;
  port: number;
};

type GrpcEndpoint = {
  addresses: GrpcAddress[];
};

export function addListener(serviceName: string, listener: K8SListener): void {
  logger.debug?.(`watch addListener ${serviceName}`);

  let listeners = listenersByServiceName.get(serviceName);
  if (!listeners) {
    listeners = new Set();
    listenersByServiceName.set(serviceName, listeners);
  }
  listeners.add(listener);

  void startWatch();
}

export function removeListener(serviceName: string, listener: K8SListener): void {
  logger.debug?.(`watch removeListener ${serviceName}`);

  const listeners = listenersByServiceName.get(serviceName);
  if (!listeners) {
    return;
  }
  listeners.delete(listener);
  if (listeners.size === 0) {
    listenersByServiceName.delete(serviceName);
  }
  // The watch keeps running — never stopping eliminates all race conditions
  // around cooperative stop/restart and the stopIntentionally flag.
}

export function getEndpoints(serviceName: string): GrpcEndpoint[] {
  return grpcEndpointByServiceName.get(serviceName) ?? [];
}

function normalizeEndpointSlice(endpointSlice: k8s.V1EndpointSlice): Endpoint | undefined {
  logger.debug?.('endpoint slice', endpointSlice);
  const endpointName = endpointSlice.metadata?.name;
  if (!endpointName) {
    return undefined;
  }

  return {
    endpointName,
    serviceName: endpointSlice.metadata?.labels?.['kubernetes.io/service-name'] ?? '',
    hosts: shuffle(
      ((endpointSlice.endpoints as k8s.V1Endpoint[] | undefined) ?? [])
        .filter(
          (endpoint) =>
            endpoint.conditions?.ready &&
            endpoint.conditions.serving &&
            !endpoint.conditions.terminating,
        )
        .flatMap((endpoint) => endpoint.addresses),
    ),
    ports: (endpointSlice.ports ?? [])
      .filter((p) => p.name && p.name.length > 0 && p.protocol === 'TCP' && p.port !== undefined)
      .map((p) => ({ portName: p.name as string, port: p.port as number })),
  };
}

async function startWatch(): Promise<void> {
  try {
    if (watchRequest !== undefined || starting) {
      return;
    }
    starting = true;

    // Cache KubeConfig and related clients to avoid creating new https.Agent
    // instances on every watch reconnection, which causes socket/FD leaks.
    if (!kc || !discoveryApi || !watchInstance || !watchNamespace) {
      kc = new k8s.KubeConfig();
      kc.loadFromDefault();
      const ns = kc.contexts[0]?.namespace;
      if (!ns) {
        throw new Error('No namespace found in KubeConfig');
      }
      watchNamespace = ns;
      discoveryApi = kc.makeApiClient(k8s.DiscoveryV1Api);
      watchInstance = new k8s.Watch(kc);
    }

    // get an initial list of endpoint slices
    const endpointSlices = await discoveryApi.listNamespacedEndpointSlice({
      namespace: watchNamespace,
    });

    // save a copy of the old endpoint map
    const oldEndpoints = new Map(endpointsByEndpointName);

    // build the new endpoint map
    const newEndpoints = endpointSlices.items
      .map(normalizeEndpointSlice)
      .filter((e): e is Endpoint => !!e);
    endpointsByEndpointName.clear();
    for (const newEndpoint of newEndpoints) {
      endpointsByEndpointName.set(newEndpoint.endpointName, newEndpoint);

      // remove the endpoint from the old endpoint map
      oldEndpoints.delete(newEndpoint.endpointName);
    }

    // find the list of all the service names that have changed
    const changedServiceNames = new Set<string>();
    for (const endpoint of oldEndpoints.values()) {
      changedServiceNames.add(endpoint.serviceName);
    }
    for (const endpoint of newEndpoints.values()) {
      changedServiceNames.add(endpoint.serviceName);
    }

    // notify the listeners
    for (const changedServiceName of changedServiceNames) {
      notifyListeners(changedServiceName);
    }

    // now start the watch, picking up from where the initial list left off
    watchRequest = await watchInstance.watch(
      `/apis/discovery.k8s.io/v1/namespaces/${watchNamespace}/endpointslices`,
      { resourceVersion: endpointSlices.metadata?.resourceVersion },
      (type, apiObj) => {
        // convert to endpoints
        const endpoint = normalizeEndpointSlice(apiObj);
        if (!endpoint) {
          return;
        }

        // update the endpoint map
        if (type === 'DELETED') {
          endpointsByEndpointName.delete(endpoint.endpointName);
        } else if (type === 'ADDED' || type === 'MODIFIED') {
          endpointsByEndpointName.set(endpoint.endpointName, endpoint);
        }

        // notify the listeners
        notifyListeners(endpoint.serviceName);
      },
      (e) => {
        watchRequest = undefined;
        logger.errorError?.(e, 'watch terminated');
        scheduleReconnect();
      },
    );
  } catch (e) {
    logger.errorError?.(e, 'watch start error');
    scheduleReconnect();
  } finally {
    starting = false;
  }
}

function scheduleReconnect(): void {
  // MSED - add proper backoff logic on restarting the watch
  if (backoffTimer !== undefined) {
    clearTimeout(backoffTimer);
  }
  backoffTimer = setTimeout(() => {
    backoffTimer = undefined;
    void startWatch();
  }, 1000);
}

function rebuildGrpcEndpoints(serviceName: string): void {
  grpcEndpointByServiceName.set(
    serviceName,
    Array.from(endpointsByEndpointName.values())
      .filter((e) => e.serviceName === serviceName)
      .flatMap((e) => {
        return e.hosts.flatMap((host) => {
          return e.ports.map((port) => ({ addresses: [{ host, ...port }] }) satisfies GrpcEndpoint);
        });
      }),
  );
}

function notifyListeners(serviceName: string): void {
  rebuildGrpcEndpoints(serviceName);

  const listeners = listenersByServiceName.get(serviceName);
  if (!listeners || listeners.size === 0) {
    return;
  }
  for (const listener of listeners) {
    logger.debug?.(`watch notifyOne ${serviceName}`);
    listener();
  }
}
