import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { afterEach, describe, expect, it, vi } from "vitest";
import { BusinessApi } from "../../src/api/client";
import {
  FLEET_POLL_INTERVAL_MS,
  startFleetPolling,
} from "../../src/features/fleet/FleetPage";
import {
  ALERT_REFRESH_DEBOUNCE_MS,
  subscribeDebouncedAlertRefresh,
} from "../../src/features/alerts/useRefresh";
import { changes, invalidateAlerts } from "../../src/realtime/alerts";
import {
  LIVE_WINDOW_MS,
  MAX_LIVE_BUFFER,
  updateLiveBuffer,
} from "../../src/features/machines/detail/MachinePage";
import {
  PREDICTION_LAG_GRACE_MS,
  PredictionCard,
  isHistoricalPrediction,
} from "../../src/features/machines/latest_prediction/PredictionCard";
import type { AlertEvent } from "../../src/types/alerts";
import type { Prediction, Telemetry } from "../../src/types/live";

function makeTelemetry(
  eventId: string,
  serverAcceptedAt: string,
  validationStatus: Telemetry["validation_status"] = "VALID",
  sequence = 1n,
): Telemetry {
  return {
    event_id: eventId,
    stream_epoch: "epoch-1",
    sequence_number: sequence,
    server_accepted_at: serverAcceptedAt,
    received_at: serverAcceptedAt,
    validation_status: validationStatus,
    features_raw: {
      product_type: "M",
      air_temperature_k: 298.1,
      process_temperature_k: 308.6,
      rotational_speed_rpm: 1500,
      torque_nm: 42.8,
      tool_wear_min: 108,
    },
  };
}

function makePrediction(
  sourceEventId: string,
  sourceServerAcceptedAt: string,
): Prediction {
  return {
    source_event_id: sourceEventId,
    stream_epoch: "epoch-1",
    sequence_number: 1n,
    source_server_accepted_at: sourceServerAcceptedAt,
    prediction_id: "pred-1",
    prediction: "NORMAL",
    failure_probability: 0.05,
    machine_state_at_prediction: "NORMAL",
    model_version: "logreg-baseline-v0",
    preprocessor_version: "onehot-standardscaler-v0",
    dataset_version: "ai4i2020-local-demo-v1",
    policy_version: "demo-risk-v1",
    completed_at: sourceServerAcceptedAt,
  };
}

describe("SSE scale and frontend throttle resilience", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("subscribes alertStream with ?scope=alerts", async () => {
    const urls: string[] = [];
    const alertEvent: AlertEvent = {
      schema_version: "1.0.0",
      type: "alert.created",
      machine_id: "M-001",
      occurred_at: "2026-12-01T00:00:00Z",
      data: {
        alert_id: "a-1",
        machine_id: "M-001",
        severity: "CRITICAL",
        status: "OPEN",
        updated_at: "2026-12-01T00:00:00Z",
      },
    };
    const api = new BusinessApi(
      "https://business.test/api/v1",
      async () => "token",
      async (input) => {
        urls.push(String(input));
        return new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(
                new TextEncoder().encode(
                  `event: alert.created\ndata: ${JSON.stringify(alertEvent)}\n\n`,
                ),
              );
              controller.close();
            },
          }),
          { headers: { "Content-Type": "text/event-stream" } },
        );
      },
    );
    const received: AlertEvent[] = [];
    let becameReady = false;
    await api.alertStream(
      new AbortController().signal,
      () => {
        becameReady = true;
      },
      (ev) => received.push(ev),
    );
    expect(becameReady).toBe(true);
    expect(urls).toEqual([
      "https://business.test/api/v1/events/stream?scope=alerts",
    ]);
    expect(received).toHaveLength(1);
    expect(received[0].data.alert_id).toBe("a-1");
  });

  it("applies 2000ms grace window in PredictionCard without hiding INVALID warnings", () => {
    const baseMs = Date.parse("2026-12-01T00:00:10.000Z");
    const pred = makePrediction("evt-1", new Date(baseMs).toISOString());
    const withinGrace = makeTelemetry(
      "evt-2",
      new Date(baseMs + PREDICTION_LAG_GRACE_MS).toISOString(),
      "VALID",
      2n,
    );
    const beyondGrace = makeTelemetry(
      "evt-3",
      new Date(baseMs + PREDICTION_LAG_GRACE_MS + 1).toISOString(),
      "VALID",
      3n,
    );
    const immediateInvalid = makeTelemetry(
      "evt-4",
      new Date(baseMs + 500).toISOString(),
      "INVALID",
      4n,
    );

    expect(isHistoricalPrediction(pred, withinGrace)).toBe(false);
    expect(isHistoricalPrediction(pred, beyondGrace)).toBe(true);
    expect(isHistoricalPrediction(pred, immediateInvalid)).toBe(true);

    const htmlWithin = renderToStaticMarkup(
      createElement(PredictionCard, {
        value: pred,
        telemetry: withinGrace,
        now: baseMs + 2000,
        freshMs: 2000,
        staleMs: 5000,
      }),
    );
    expect(htmlWithin).not.toContain("Based on older data");

    const htmlBeyond = renderToStaticMarkup(
      createElement(PredictionCard, {
        value: pred,
        telemetry: beyondGrace,
        now: baseMs + 2001,
        freshMs: 2000,
        staleMs: 5000,
      }),
    );
    expect(htmlBeyond).toContain("Based on older data");
  });

  it("maintains a 60s live window capped at MAX_LIVE_BUFFER=120", () => {
    const baseMs = Date.parse("2026-12-01T00:00:00.000Z");
    const expired = makeTelemetry(
      "evt-old",
      new Date(baseMs).toISOString(),
      "VALID",
      1n,
    );
    const recent = makeTelemetry(
      "evt-new",
      new Date(baseMs + LIVE_WINDOW_MS + 1000).toISOString(),
      "VALID",
      2n,
    );
    const afterPrune = updateLiveBuffer([expired], recent);
    expect(afterPrune.map((t) => t.event_id)).toEqual(["evt-new"]);

    // 10 Hz burst over 15 seconds (150 items inside 60s window) -> capped cleanly at 120
    let buffer: Telemetry[] = [];
    for (let i = 0; i < 150; i++) {
      buffer = updateLiveBuffer(
        buffer,
        makeTelemetry(
          `burst-${i}`,
          new Date(baseMs + i * 100).toISOString(),
          "VALID",
          BigInt(i + 1),
        ),
      );
    }
    expect(MAX_LIVE_BUFFER).toBe(120);
    expect(buffer).toHaveLength(120);
    expect(buffer[0].event_id).toBe("burst-30");
    expect(buffer[119].event_id).toBe("burst-149");
  });

  it("polls FleetPage only while visible every 10000ms and cleans up", async () => {
    vi.useFakeTimers();
    let visibility: DocumentVisibilityState = "visible";
    let ticks = 0;
    const stop = startFleetPolling(
      () => {
        ticks++;
      },
      FLEET_POLL_INTERVAL_MS,
      () => visibility,
    );
    await vi.advanceTimersByTimeAsync(FLEET_POLL_INTERVAL_MS);
    expect(ticks).toBe(1);
    visibility = "hidden";
    await vi.advanceTimersByTimeAsync(FLEET_POLL_INTERVAL_MS * 2);
    expect(ticks).toBe(1);
    visibility = "visible";
    await vi.advanceTimersByTimeAsync(FLEET_POLL_INTERVAL_MS);
    expect(ticks).toBe(2);
    stop();
    await vi.advanceTimersByTimeAsync(FLEET_POLL_INTERVAL_MS * 2);
    expect(ticks).toBe(2);
  });

  it("debounces rapid alert SSE bursts into a single refresh tick", async () => {
    vi.useFakeTimers();
    const doc = {
      visibilityState: "visible" as DocumentVisibilityState,
      listeners: new Map<string, Set<EventListener>>(),
      addEventListener(type: string, cb: EventListener) {
        if (!this.listeners.has(type)) this.listeners.set(type, new Set());
        this.listeners.get(type)!.add(cb);
      },
      removeEventListener(type: string, cb: EventListener) {
        this.listeners.get(type)?.delete(cb);
      },
    };
    vi.stubGlobal("document", doc);
    try {
      let refreshes = 0;
      const stop = subscribeDebouncedAlertRefresh(
        () => {
          refreshes++;
        },
        ALERT_REFRESH_DEBOUNCE_MS,
        () => "visible",
      );
      for (let i = 0; i < 15; i++) {
        invalidateAlerts();
        await vi.advanceTimersByTimeAsync(50);
      }
      expect(refreshes).toBe(0);
      await vi.advanceTimersByTimeAsync(ALERT_REFRESH_DEBOUNCE_MS);
      expect(refreshes).toBe(1);
      expect(changes).toBeDefined();
      stop();
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
