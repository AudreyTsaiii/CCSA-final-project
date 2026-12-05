// game-server metrics (contracts/metrics.json): no labels beyond what Prometheus adds.
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';

export const BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5];

export function createMetrics() {
  const registry = new Registry();
  collectDefaultMetrics({ register: registry });
  const roundsInterrupted = new Counter({ name: 'drawguess_rounds_interrupted_total', help: 'Rounds that did not finish normally', registers: [registry] });
  let scraped = false;
  let pendingInterrupted = 0;
  return {
    registry,
    wsConnections: new Gauge({ name: 'drawguess_ws_connections', help: 'Open WebSocket connections on this pod', registers: [registry] }),
    roomsActive: new Gauge({ name: 'drawguess_rooms_active', help: 'Active rooms (global, from rooms:active)', registers: [registry] }),
    strokeFanout: new Histogram({ name: 'drawguess_stroke_fanout_seconds', help: 'Stroke received to forwarded to the room clients on this pod', buckets: BUCKETS, registers: [registry] }),
    reconnects: new Counter({ name: 'drawguess_reconnects_total', help: 'Joins with lastSeq (reconnects)', registers: [registry] }),
    // D6 (P2-4): incremented by the surviving pod whose script counted the round (Redis keeps the
    // total of all pods in stats:rounds_interrupted). A pod started after an outage may count one
    // before Prometheus first scraped it: held back until then, so its series is seen at 0 first
    // and increase() sees the count.
    roundsInterrupted,
    interrupted() {
      if (scraped) roundsInterrupted.inc();
      else pendingInterrupted++;
    },
    scraped() {
      scraped = true;
      if (pendingInterrupted > 0) roundsInterrupted.inc(pendingInterrupted);
      pendingInterrupted = 0;
    },
    // P2-5a: this pod's view of ai:last_ok (read every 100 ms, game.ts AI_CHECK_MS)
    aiCircuitOpen: new Gauge({ name: 'drawguess_ai_circuit_open', help: '1 while the AI circuit is open', registers: [registry] }),
  };
}
export type Metrics = ReturnType<typeof createMetrics>;
