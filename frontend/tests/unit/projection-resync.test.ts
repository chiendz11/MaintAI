import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
import { BusinessApi } from "../../src/api/client";
import {
  ActiveAlertsSummary,
  MlFailureBanner,
} from "../../src/features/machines/detail/MachinePage";
import { ProcessingCard } from "../../src/features/machines/processing_status/ProcessingCard";
import { emptyLive, mergeLive } from "../../src/realtime/reducers";
import { watchMachine } from "../../src/realtime/sse";
import type { LiveSnapshot, Processing } from "../../src/types/live";

function snapshot(sequence: number | null): LiveSnapshot {
  return {
    machine_id: "M-001",
    as_of: "2026-11-04T00:00:00Z",
    latest_processing: null,
    latest_valid_prediction: null,
    telemetry:
      sequence === null
        ? null
        : {
            event_id: `e-${sequence}`,
            stream_epoch: "fixture",
            sequence_number: BigInt(sequence),
            server_accepted_at: "2026-11-04T00:00:00Z",
            received_at: "2026-11-04T00:00:00Z",
            features_raw: {},
            validation_status: "UNVERIFIED",
          },
  };
}

it("periodic authoritative REST repairs a missed resync while SSE remains open", async () => {
  vi.useFakeTimers();
  let reads = 0;
  const states: LiveSnapshot[] = [];
  const api = {
    live: async () => snapshot(++reads === 1 ? 99 : null),
    stream: async (
      _machine: string,
      signal: AbortSignal,
      ready: () => void,
    ) => {
      ready();
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    },
  } as unknown as import("../../src/api/client").MachineApi;
  const stop = watchMachine(api, "M-001", {
    state: (value) => states.push(value),
    connection() {},
    error() {},
  });
  try {
    await vi.advanceTimersByTimeAsync(10);
    expect(states.at(-1)?.telemetry?.sequence_number).toBe(99n);
    await vi.advanceTimersByTimeAsync(30000);
    expect(states.at(-1)?.telemetry).toBeNull();
  } finally {
    stop();
    await vi.advanceTimersByTimeAsync(1);
    vi.useRealTimers();
  }
});

it("buffers live updates received during an authoritative REST refresh", async () => {
  vi.useFakeTimers();
  let reads = 0;
  let finish: (value: LiveSnapshot) => void;
  let liveEvent: (value: import("../../src/types/live").LiveEvent) => void;
  const states: LiveSnapshot[] = [];
  const api = {
    live: async () =>
      ++reads === 1
        ? snapshot(99)
        : new Promise<LiveSnapshot>((resolve) => {
            finish = resolve;
          }),
    stream: async (
      _machine: string,
      signal: AbortSignal,
      ready: () => void,
      event: typeof liveEvent,
    ) => {
      liveEvent = event;
      ready();
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    },
  } as unknown as import("../../src/api/client").MachineApi;
  const stop = watchMachine(api, "M-001", {
    state: (value) => states.push(value),
    connection() {},
    error() {},
  });
  try {
    await vi.advanceTimersByTimeAsync(30010);
    liveEvent!({
      schema_version: "1.0.0",
      type: "telemetry.received",
      machine_id: "M-001",
      occurred_at: "2026-11-04T00:00:00Z",
      data: snapshot(2).telemetry!,
    });
    finish!(snapshot(1));
    await vi.advanceTimersByTimeAsync(1);
    expect(states.at(-1)?.telemetry?.sequence_number).toBe(2n);
  } finally {
    stop();
    await vi.advanceTimersByTimeAsync(1);
    vi.useRealTimers();
  }
});

it("resync and a reconnect replace old generation cursors with a REST snapshot", async () => {
  vi.useFakeTimers();
  let reads = 0;
  let controller: ReadableStreamDefaultController<Uint8Array>;
  const states: LiveSnapshot[] = [];
  const api = new BusinessApi(
    "https://business.test/api/v1",
    async () => "token",
    async (input) => {
      if (String(input).includes("/events/stream"))
        return new Response(
          new ReadableStream({
            start(value) {
              controller = value;
            },
          }),
          { headers: { "Content-Type": "text/event-stream" } },
        );
      const sequence = ++reads === 1 ? 99 : 1;
      return new Response(
        JSON.stringify({
          machine_id: "M-001",
          as_of: "2026-11-04T00:00:00Z",
          telemetry: {
            event_id: `e-${sequence}`,
            stream_epoch: "fixture",
            sequence_number: sequence,
            server_accepted_at: "2026-11-04T00:00:00Z",
            received_at: "2026-11-04T00:00:00Z",
            features_raw: {},
            validation_status: "UNVERIFIED",
          },
          latest_processing: null,
          latest_valid_prediction: null,
        }),
        { headers: { "Content-Type": "application/json" } },
      );
    },
  );
  const stop = watchMachine(api, "M-001", {
    state: (value) => states.push(value),
    connection() {},
    error() {},
  });
  try {
    await vi.advanceTimersByTimeAsync(10);
    expect(states.at(-1)?.telemetry?.sequence_number).toBe(99n);
    const envelope = {
      schema_version: "1.0.0",
      type: "projection.resync",
      machine_id: null,
      occurred_at: "2026-11-04T00:00:00Z",
      data: { generation_id: "new", updated_at: "2026-11-04T00:00:00Z" },
    };
    controller!.enqueue(
      new TextEncoder().encode(
        `event: projection.resync\ndata: ${JSON.stringify(envelope)}\n\n`,
      ),
    );
    await vi.advanceTimersByTimeAsync(1500);
    expect(reads).toBe(2);
    expect(states.at(-1)?.telemetry?.sequence_number).toBe(1n);
    // A missed notification is recovered by the same reset on a later reconnect.
    controller!.close();
    await vi.advanceTimersByTimeAsync(1500);
    expect(reads).toBe(3);
    expect(states.at(-1)?.telemetry?.sequence_number).toBe(1n);
  } finally {
    stop();
    await vi.advanceTimersByTimeAsync(1);
    vi.useRealTimers();
  }
});

function makeProcessing(
  seq: bigint,
  status: Processing["processing_status"],
  failureCode: string | null = null,
): Processing {
  return {
    source_event_id: `e-${seq}`,
    stream_epoch: "fixture",
    sequence_number: seq,
    processing_status: status,
    validation_status: status === "PENDING" ? null : "VALID",
    updated_at: "2026-12-03T00:00:00Z",
    failure_code: failureCode,
  };
}

describe("latest_processing failover transitions and MachinePage banner", () => {
  it("replaces newer PENDING with older FAILED, rejects later PENDING regression, and recovers on COMPLETED", () => {
    const base = {
      ...snapshot(102),
      latest_processing: makeProcessing(102n, "PENDING"),
    };
    const afterFailed = mergeLive(base, {
      schema_version: "1.0.0",
      type: "processing.status_changed",
      machine_id: "M-001",
      occurred_at: "2026-12-03T00:00:03Z",
      data: makeProcessing(101n, "FAILED", "ML_CONNECTION_FAILED"),
    });
    expect(afterFailed.latest_processing?.processing_status).toBe("FAILED");
    expect(afterFailed.latest_processing?.sequence_number).toBe(101n);
    expect(afterFailed.latest_processing?.failure_code).toBe(
      "ML_CONNECTION_FAILED",
    );

    const afterNewerPending = mergeLive(afterFailed, {
      ...snapshot(103),
      latest_processing: makeProcessing(103n, "PENDING"),
    });
    expect(afterNewerPending.telemetry?.sequence_number).toBe(103n);
    expect(afterNewerPending.latest_processing?.processing_status).toBe(
      "FAILED",
    );
    expect(afterNewerPending.latest_processing?.sequence_number).toBe(101n);

    expect(() =>
      mergeLive(base, {
        ...emptyLive("M-001"),
        latest_processing: {
          ...makeProcessing(102n, "FAILED", "ML_CONNECTION_FAILED"),
          source_event_id: "different-event",
        },
      }),
    ).toThrow(/Source identity conflict; REST resync required/);

    const recovered = mergeLive(afterNewerPending, {
      schema_version: "1.0.0",
      type: "processing.status_changed",
      machine_id: "M-001",
      occurred_at: "2026-12-03T00:00:05Z",
      data: makeProcessing(103n, "COMPLETED"),
    });
    expect(recovered.latest_processing?.processing_status).toBe("COMPLETED");
    expect(recovered.latest_processing?.sequence_number).toBe(103n);
  });

  it("renders ML failure banner on FAILED and hides it on COMPLETED", () => {
    const failedProc = makeProcessing(101n, "FAILED", "ML_CONNECTION_FAILED");
    const bannerHtml = renderToStaticMarkup(
      createElement(MlFailureBanner, { processing: failedProc }),
    );
    expect(bannerHtml).toContain("Dịch vụ dự đoán ML tạm gián đoạn");
    expect(bannerHtml).toContain("ML_CONNECTION_FAILED");
    expect(bannerHtml).toContain("Fail-Closed");

    const completedHtml = renderToStaticMarkup(
      createElement(MlFailureBanner, {
        processing: makeProcessing(103n, "COMPLETED"),
      }),
    );
    expect(completedHtml).toBe("");

    const cardHtml = renderToStaticMarkup(
      createElement(ProcessingCard, { value: failedProc }),
    );
    expect(cardHtml).toContain("Inference unavailable · ML_CONNECTION_FAILED");
    expect(cardHtml).toContain("FAILED");
  });

  it("navigates straight to alert detail for 1 active alert and /alerts for >1", () => {
    const singleHandler = vi.fn();
    const singleEl = ActiveAlertsSummary({
      detail: {
        machine_id: "M-001",
        display_name: "M-001",
        state: "CRITICAL",
        data_status: "VALID",
        last_seen_at: "2026-12-03T00:00:00Z",
        latest_sensor: null,
        latest_prediction: null,
        active_alerts: ["alt_only_one"],
      },
      metadataError: false,
      onOpenAlert: singleHandler,
    });
    expect(renderToStaticMarkup(singleEl)).toContain("1 active alert");
    singleEl.props.onClick();
    expect(singleHandler).toHaveBeenCalledWith("alt_only_one");

    const multiHandler = vi.fn();
    const multiEl = ActiveAlertsSummary({
      detail: {
        machine_id: "M-001",
        display_name: "M-001",
        state: "CRITICAL",
        data_status: "VALID",
        last_seen_at: "2026-12-03T00:00:00Z",
        latest_sensor: null,
        latest_prediction: null,
        active_alerts: ["alt_1", "alt_2"],
      },
      metadataError: false,
      onOpenAlert: multiHandler,
    });
    expect(renderToStaticMarkup(multiEl)).toContain("2 active alerts");
    multiEl.props.onClick();
    expect(multiHandler).toHaveBeenCalledWith(null);
  });
});
