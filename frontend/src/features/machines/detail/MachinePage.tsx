import { useAlertRefresh } from "../../alerts/useRefresh";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ArrowLeft, RefreshCw } from "lucide-react";
import type { MachineApi } from "../../../api/client";
import type { ProcessingRecord, RawRecord } from "../../../types/history";
import type { MachineDetail, Processing, Telemetry } from "../../../types/live";
import { emptyLive } from "../../../realtime/reducers";
import { watchMachine, type Connection } from "../../../realtime/sse";
import { freshness } from "../../../realtime/freshness";
import type { RuntimeConfig } from "../../../app/config";
import type { TrendFeatureKey } from "../../../shared/physical-guardrails";
import { Badge, ErrorNotice } from "../../../shared/ui";
import { TelemetryCard } from "../live_telemetry/TelemetryCard";
import { PredictionCard } from "../latest_prediction/PredictionCard";
import { ProcessingCard } from "../processing_status/ProcessingCard";
import {
  buildFeatureTrendSeries,
  FeatureTrendChart,
  HistoryPanel,
} from "./HistoryPanel";

export const LIVE_WINDOW_MS = 60_000;
export const MAX_LIVE_BUFFER = 120;

export function updateLiveBuffer(
  prev: Telemetry[],
  incoming: Telemetry,
): Telemetry[] {
  const filtered = prev.filter((item) => item.event_id !== incoming.event_id);
  const sorted = [...filtered, incoming].sort(
    (a, b) =>
      Date.parse(a.received_at || a.server_accepted_at) -
      Date.parse(b.received_at || b.server_accepted_at),
  );
  if (sorted.length === 0) return sorted;
  const newest = sorted[sorted.length - 1];
  const latestTs = Date.parse(newest.received_at || newest.server_accepted_at);
  const windowed = Number.isFinite(latestTs)
    ? sorted.filter((item) => {
        const ts = Date.parse(item.received_at || item.server_accepted_at);
        return !Number.isFinite(ts) || latestTs - ts <= LIVE_WINDOW_MS;
      })
    : sorted;
  return windowed.slice(-MAX_LIVE_BUFFER);
}

export function ActiveAlertsSummary({
  detail,
  metadataError,
  onOpenAlert,
}: {
  detail: MachineDetail | null;
  metadataError: boolean;
  onOpenAlert?: (id: string | null) => void;
}) {
  if (!detail) {
    return (
      <span>
        {metadataError
          ? "Thông tin bổ sung chưa khả dụng"
          : "Đang tải thông tin bổ sung…"}
      </span>
    );
  }
  const label =
    detail.active_alerts.length === 1
      ? "1 active alert"
      : `${detail.active_alerts.length} active alerts`;
  if (detail.active_alerts.length > 0 && onOpenAlert) {
    return (
      <button
        type="button"
        className="active-alerts-button"
        onClick={() =>
          onOpenAlert(
            detail.active_alerts.length === 1 ? detail.active_alerts[0] : null,
          )
        }
      >
        {label}
      </button>
    );
  }
  return <span>{label}</span>;
}

export function MlFailureBanner({
  processing,
}: {
  processing: Processing | null;
}) {
  if (processing?.processing_status !== "FAILED") return null;
  return (
    <div className="notice error ml-failure-banner" role="alert">
      <div>
        <strong>
          Dịch vụ dự đoán ML tạm gián đoạn ·{" "}
          {processing.failure_code ?? "ML_UNAVAILABLE"}
        </strong>
        <p>
          Dữ liệu cảm biến vẫn được ghi nhận bình thường; hệ thống giữ nguyên
          kết quả dự đoán hợp lệ gần nhất (Fail-Closed).
        </p>
      </div>
      <Badge value="FAILED" />
    </div>
  );
}

export function MachinePage({
  machine,
  api,
  config,
  back,
  connection,
  onOpenAlert,
}: {
  machine: string;
  api: MachineApi;
  config: RuntimeConfig;
  back: () => void;
  connection: (value: Connection) => void;
  onOpenAlert?: (id: string | null) => void;
}) {
  const [value, setValue] = useState(() => emptyLive(machine)),
    [liveBuffer, setLiveBuffer] = useState<Telemetry[]>([]),
    [trendMode, setTrendMode] = useState<TrendFeatureKey>("ALL"),
    [seedItems, setSeedItems] = useState<(ProcessingRecord | RawRecord)[]>([]),
    [historyPanelItems, setHistoryPanelItems] = useState<
      (ProcessingRecord | RawRecord)[]
    >([]),
    [seedAnchor, setSeedAnchor] = useState<string | null>(null),
    [detail, setDetail] = useState<MachineDetail | null>(null),
    [error, setError] = useState<unknown>(null),
    [metadataError, setMetadataError] = useState(false),
    [revision, setRevision] = useState(0),
    [now, setNow] = useState(Date.now());
  const [alertRevision] = useAlertRefresh();
  const [historyOpen, setHistoryOpen] = useState(false);
  const trendSectionRef = useRef<HTMLDivElement | null>(null);
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, []);
  useEffect(() => {
    setValue(emptyLive(machine));
    setLiveBuffer([]);
    setTrendMode("ALL");
    setSeedItems([]);
    setHistoryPanelItems([]);
    setSeedAnchor(null);
    setError(null);
    setDetail(null);
    setMetadataError(false);
    const stop = watchMachine(api, machine, {
      state: (snapshot) => {
        setValue(snapshot);
        if (snapshot.telemetry) {
          const incoming = snapshot.telemetry;
          setLiveBuffer((prev) => updateLiveBuffer(prev, incoming));
        }
      },
      connection,
      error: setError,
    });
    return () => {
      stop();
    };
  }, [api, machine, revision, connection]);
  useEffect(() => {
    const request = new AbortController();
    api
      .detail(machine, request.signal)
      .then((result) => {
        if (!request.signal.aborted) setDetail(result);
      })
      .catch(() => {
        if (!request.signal.aborted) setMetadataError(true);
      });
    return () => request.abort();
  }, [api, machine, revision, alertRevision]);

  useEffect(() => {
    if (seedAnchor !== null) return;
    const candidate =
      value.telemetry?.server_accepted_at ??
      value.telemetry?.received_at ??
      detail?.last_seen_at ??
      null;
    if (candidate && Number.isFinite(Date.parse(candidate))) {
      setSeedAnchor(candidate);
    }
  }, [seedAnchor, value.telemetry, detail?.last_seen_at]);

  useEffect(() => {
    if (!api.history || !seedAnchor) return;
    const anchorMs = Date.parse(seedAnchor);
    if (!Number.isFinite(anchorMs)) return;
    const request = new AbortController();
    const query = {
      from: new Date(anchorMs - 5 * 60 * 1000).toISOString(),
      to: new Date(anchorMs + 5 * 1000).toISOString(),
      limit: "60",
    };
    api.history
      .page(machine, "PROCESSING", query, request.signal)
      .then((page) => {
        if (request.signal.aborted) return null;
        if (page.items.length > 0) {
          setSeedItems(page.items);
          return null;
        }
        return api.history!.page(machine, "RAW", query, request.signal);
      })
      .then((rawPage) => {
        if (rawPage && !request.signal.aborted) {
          setSeedItems(rawPage.items);
        }
      })
      .catch(() => {
        // Warm start is best-effort; SSE live buffer updates continue uninterrupted.
      });
    return () => request.abort();
  }, [api, machine, revision, seedAnchor]);

  const handleSelectFeature = useCallback((feature: TrendFeatureKey) => {
    setTrendMode(feature);
    trendSectionRef.current?.scrollIntoView({
      behavior: "smooth",
      block: "nearest",
    });
  }, []);

  const trendSeries = useMemo(
    () =>
      buildFeatureTrendSeries(
        [...seedItems, ...historyPanelItems],
        liveBuffer,
        MAX_LIVE_BUFFER,
      ),
    [seedItems, historyPanelItems, liveBuffer],
  );

  const predictionStatus = freshness(
    value.latest_valid_prediction?.source_server_accepted_at,
    now,
    config.freshMs,
    config.staleMs,
  );
  const aiDegraded =
    value.latest_processing?.processing_status === "FAILED" ||
    predictionStatus === "STALE" ||
    (Boolean(value.latest_valid_prediction) &&
      Boolean(value.telemetry) &&
      value.latest_valid_prediction!.source_event_id !==
        value.telemetry!.event_id);
  const aiLastSeenAt =
    value.latest_valid_prediction?.completed_at ??
    value.latest_processing?.updated_at ??
    null;

  return (
    <>
      <button className="back-link" onClick={back}>
        <ArrowLeft size={15} />
        Danh sách thiết bị
      </button>
      <div className="page-heading">
        <div>
          <p className="eyebrow">THIẾT BỊ / CHI TIẾT</p>
          <h1>{detail?.display_name ?? machine}</h1>
          <p className="subtitle">Ba nguồn dữ liệu. Một góc nhìn rõ ràng.</p>
        </div>
        <button
          className="button secondary"
          onClick={() => setRevision((count) => count + 1)}
        >
          <RefreshCw size={16} />
          Đồng bộ lại
        </button>
      </div>
      <div className="machine-context">
        <span className="machine-id">{machine}</span>
        {detail && <Badge value={detail.state} />}
        <ActiveAlertsSummary
          detail={detail}
          metadataError={metadataError}
          onOpenAlert={onOpenAlert}
        />
      </div>
      <MlFailureBanner processing={value.latest_processing} />
      <ErrorNotice
        error={error}
        retry={() => setRevision((count) => count + 1)}
      />
      <div className="live-grid">
        <TelemetryCard
          value={value.telemetry}
          now={now}
          freshMs={config.freshMs}
          staleMs={config.staleMs}
          onSelectFeature={handleSelectFeature}
        />
        <PredictionCard
          value={value.latest_valid_prediction}
          telemetry={value.telemetry}
          now={now}
          freshMs={config.freshMs}
          staleMs={config.staleMs}
        />
      </div>
      <div ref={trendSectionRef}>
        <FeatureTrendChart
          series={trendSeries}
          mode={trendMode}
          onSelectMode={setTrendMode}
          aiLastSeenAt={aiLastSeenAt}
          aiDegraded={aiDegraded}
        />
      </div>
      <ProcessingCard value={value.latest_processing} />
      <button
        className="button secondary"
        onClick={() => setHistoryOpen((open) => !open)}
      >
        Lịch sử
      </button>
      {historyOpen && api.history && (
        <HistoryPanel
          key={machine}
          api={api.history}
          machine={machine}
          liveTelemetry={liveBuffer}
          selectedFeature={trendMode}
          onSelectFeature={(feature) => {
            if (feature) setTrendMode(feature);
          }}
          aiLastSeenAt={aiLastSeenAt}
          aiDegraded={aiDegraded}
          hideTrendChart
          onItemsLoaded={setHistoryPanelItems}
        />
      )}
      <p className="snapshot-note">
        REST snapshot:{" "}
        {value.as_of
          ? new Date(value.as_of).toLocaleString("vi-VN")
          : "Chưa đồng bộ"}{" "}
        · Mỗi vùng giữ source event và tuổi dữ liệu riêng.
      </p>
    </>
  );
}
