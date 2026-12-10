import { useAlertRefresh } from "../alerts/useRefresh";
import { useEffect, useMemo, useState } from "react";
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  Bell,
  CheckCircle2,
  LayoutGrid,
  List,
  RefreshCw,
  Search,
  ShieldAlert,
} from "lucide-react";
import type { MachineApi } from "../../api/client";
import { pathSegment } from "../../api/client";
import type { AlertApi, AlertPage } from "../../types/alerts";
import type { MachineItem, MachinePage } from "../../types/live";
import {
  getFleetMachineHealth,
  subscribeFleetHealth,
  type FleetMachineHealth,
} from "../../realtime/reducers";
import type { PhysicalStatus } from "../../shared/physical-guardrails";
import { age, Badge, date, ErrorNotice } from "../../shared/ui";

type SortMode = "default" | "fallback";
type ViewMode = "grid" | "table";
type FilterBucket =
  | ""
  | "NORMAL"
  | "WATCH"
  | "HIGH"
  | "CRITICAL"
  | "INVALID"
  | "UNKNOWN"
  | "ATTENTION"
  | "DATA_ISSUE";

const BACKEND_STATES = new Set([
  "NORMAL",
  "WATCH",
  "HIGH",
  "CRITICAL",
  "INVALID",
  "UNKNOWN",
]);

const STATE_LEGEND: {
  state: "NORMAL" | "WATCH" | "HIGH" | "CRITICAL" | "INVALID" | "UNKNOWN";
  label: string;
  hint: string;
}[] = [
  { state: "NORMAL", label: "NORMAL", hint: "Bình thường" },
  { state: "WATCH", label: "WATCH", hint: "Theo dõi" },
  { state: "HIGH", label: "HIGH", hint: "Rủi ro cao" },
  { state: "CRITICAL", label: "CRITICAL", hint: "Nguy cấp" },
  { state: "INVALID", label: "INVALID", hint: "Dữ liệu lỗi" },
  { state: "UNKNOWN", label: "UNKNOWN", hint: "Mất / chưa có dữ liệu" },
];

const SEVERITY_ORDER: Record<string, number> = {
  CRITICAL: 5,
  HIGH: 4,
  WATCH: 3,
  INVALID: 2,
  UNKNOWN: 1,
  NORMAL: 0,
};

export const FLEET_POLL_INTERVAL_MS = 10_000;

export function startFleetPolling(
  onTick: () => void,
  intervalMs = FLEET_POLL_INTERVAL_MS,
  getVisibility: () => DocumentVisibilityState | undefined = () =>
    typeof document !== "undefined" ? document.visibilityState : "visible",
): () => void {
  const timer = setInterval(() => {
    if (getVisibility() === "visible") onTick();
  }, intervalMs);
  return () => clearInterval(timer);
}

const PHYSICAL_RANK: Record<PhysicalStatus, number> = {
  CRITICAL: 3,
  WARNING: 2,
  NORMAL: 1,
};

function isMachineAiDegraded(
  item: MachineItem,
  health?: FleetMachineHealth,
): boolean {
  if (item.state === "UNKNOWN" || item.latest_risk_score === null) return true;
  if (
    health?.processing_status &&
    ["FAILED", "RETRYING"].includes(health.processing_status)
  ) {
    return true;
  }
  if (health?.telemetry_accepted_at && health?.prediction_accepted_at) {
    const lagMs =
      Date.parse(health.telemetry_accepted_at) -
      Date.parse(health.prediction_accepted_at);
    if (Number.isFinite(lagMs) && lagMs > 15000) return true;
  }
  return false;
}

function matchesFilter(itemState: string, filter: FilterBucket): boolean {
  if (!filter) return true;
  if (filter === "ATTENTION")
    return (
      itemState === "WATCH" || itemState === "HIGH" || itemState === "CRITICAL"
    );
  if (filter === "DATA_ISSUE")
    return itemState === "INVALID" || itemState === "UNKNOWN";
  return itemState === filter;
}

function formatSyncTime(epochMs: number | null): string {
  if (!epochMs) return "—";
  return new Date(epochMs).toLocaleTimeString("vi-VN", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function stateCssClass(state: string): string {
  switch (state) {
    case "NORMAL":
      return "is-normal";
    case "WATCH":
      return "is-watch";
    case "HIGH":
      return "is-high";
    case "CRITICAL":
      return "is-critical";
    case "INVALID":
      return "is-invalid";
    default:
      return "is-unknown";
  }
}

export function FleetPage({
  api,
  open,
  openAlert,
  viewMode,
  onViewModeChange,
}: {
  api: MachineApi & Partial<Pick<AlertApi, "alerts">>;
  open: (machine: string) => void;
  openAlert?: (id: string | null) => void;
  viewMode?: ViewMode;
  onViewModeChange?: (mode: ViewMode) => void;
}) {
  const [filter, setFilter] = useState<FilterBucket>(""),
    [searchQuery, setSearchQuery] = useState(""),
    [sortMode, setSortMode] = useState<SortMode>("fallback"),
    [internalView, setInternalView] = useState<ViewMode>("grid"),
    [offset, setOffset] = useState(0),
    [revision, setRevision] = useState(0),
    [fleetTick, setFleetTick] = useState(0);
  const [page, setPage] = useState<MachinePage | null>(null),
    [summaryItems, setSummaryItems] = useState<MachineItem[]>([]),
    [summaryTotal, setSummaryTotal] = useState<number | null>(null),
    [openAlerts, setOpenAlerts] = useState<AlertPage | null>(null),
    [error, setError] = useState<unknown>(null),
    [loading, setLoading] = useState(true),
    [syncing, setSyncing] = useState(false),
    [lastSyncedAt, setLastSyncedAt] = useState<number | null>(null),
    [machine, setMachine] = useState("");
  const [alertRevision] = useAlertRefresh();

  const activeView = viewMode ?? internalView;
  const setView = (next: ViewMode) => {
    if (onViewModeChange) onViewModeChange(next);
    else setInternalView(next);
  };

  // Fetch all machines unfiltered when fleet fits within 50 items so KPI counts stay live and filtering is instant;
  // only push exact single-state filtering to the server when the fleet spans multiple pages (>50 machines).
  const apiState =
    (summaryTotal ?? page?.total ?? 0) > 50 && BACKEND_STATES.has(filter)
      ? filter
      : "";

  useEffect(() => {
    return subscribeFleetHealth(() => {
      setFleetTick((value) => value + 1);
    });
  }, []);

  useEffect(() => {
    const request = new AbortController();
    const isInitial = page === null;
    if (isInitial) setLoading(true);
    else setSyncing(true);

    api
      .fleet(apiState, offset, request.signal)
      .then((value) => {
        if (request.signal.aborted) return;
        setError(null);
        setPage(value);
        setLastSyncedAt(Date.now());
        if (!apiState && offset === 0) {
          setSummaryItems(value.items);
          setSummaryTotal(value.total);
        }
      })
      .catch((caught) => {
        if (!request.signal.aborted) setError(caught);
      })
      .finally(() => {
        if (!request.signal.aborted) {
          setLoading(false);
          setSyncing(false);
        }
      });
    return () => request.abort();
  }, [api, apiState, offset, revision, alertRevision]);

  useEffect(() => {
    if (!api.alerts) return;
    const request = new AbortController();
    api
      .alerts({ status: "OPEN", offset: 0 }, request.signal)
      .then((value) => {
        if (!request.signal.aborted) setOpenAlerts(value);
      })
      .catch(() => {
        /* Non-blocking exception feed: never interrupt Fleet overview if alerts feed fails transiently. */
      });
    return () => request.abort();
  }, [api, revision, alertRevision]);

  useEffect(() => {
    let activePoll: AbortController | null = null;
    const stopPolling = startFleetPolling(() => {
      activePoll?.abort();
      const poll = new AbortController();
      activePoll = poll;
      api
        .fleet(apiState, offset, poll.signal)
        .then((value) => {
          if (poll.signal.aborted) return;
          setError(null);
          setPage(value);
          setLastSyncedAt(Date.now());
          if (!apiState && offset === 0) {
            setSummaryItems(value.items);
            setSummaryTotal(value.total);
          }
        })
        .catch(() => {
          /* Silent background refresh keeps the last rendered snapshot intact. */
        });
      if (api.alerts) {
        api
          .alerts({ status: "OPEN", offset: 0 }, poll.signal)
          .then((value) => {
            if (!poll.signal.aborted) setOpenAlerts(value);
          })
          .catch(() => {});
      }
    });
    return () => {
      stopPolling();
      activePoll?.abort();
    };
  }, [api, apiState, offset]);

  const counts = useMemo(() => {
    const source = summaryItems.length > 0 ? summaryItems : (page?.items ?? []);
    const map = {
      total: summaryTotal ?? page?.total ?? source.length,
      NORMAL: 0,
      WATCH: 0,
      HIGH: 0,
      CRITICAL: 0,
      INVALID: 0,
      UNKNOWN: 0,
    };
    for (const item of source) {
      if (item.state in map) {
        map[item.state as keyof typeof map]++;
      }
    }
    return {
      total: map.total,
      normal: map.NORMAL,
      attention: map.WATCH + map.HIGH + map.CRITICAL,
      dataIssue: map.INVALID + map.UNKNOWN,
      byState: map,
    };
  }, [summaryItems, summaryTotal, page]);

  const degradedCount = useMemo(() => {
    void fleetTick;
    if (!page) return 0;
    return page.items.filter((item) =>
      isMachineAiDegraded(item, getFleetMachineHealth(item.machine_id)),
    ).length;
  }, [page, fleetTick]);

  const filteredItems = useMemo(() => {
    if (!page) return [];
    const needle = searchQuery.trim().toLowerCase();
    return page.items.filter((item) => {
      if (!apiState && !matchesFilter(item.state, filter)) return false;
      if (
        needle &&
        !item.machine_id.toLowerCase().includes(needle) &&
        !item.display_name.toLowerCase().includes(needle)
      ) {
        return false;
      }
      return true;
    });
  }, [page, apiState, filter, searchQuery]);

  // Fixed natural machine order in Grid view so tiles never jump across updates
  const gridItems = useMemo(() => {
    return [...filteredItems].sort((a, b) =>
      a.machine_id.localeCompare(b.machine_id, undefined, { numeric: true }),
    );
  }, [filteredItems]);

  const tableItems = useMemo(() => {
    void fleetTick;
    if (sortMode === "default") return gridItems;
    return [...filteredItems].sort((a, b) => {
      const healthA = getFleetMachineHealth(a.machine_id);
      const healthB = getFleetMachineHealth(b.machine_id);
      const rankA = healthA ? PHYSICAL_RANK[healthA.physicalHealth.status] : 0;
      const rankB = healthB ? PHYSICAL_RANK[healthB.physicalHealth.status] : 0;
      const alertRankA = rankA >= 2 ? rankA : 0;
      const alertRankB = rankB >= 2 ? rankB : 0;
      if (alertRankA !== alertRankB) return alertRankB - alertRankA;

      const scoreA = a.latest_risk_score ?? -1;
      const scoreB = b.latest_risk_score ?? -1;
      if (scoreA !== scoreB) return scoreB - scoreA;
      return a.machine_id.localeCompare(b.machine_id, undefined, {
        numeric: true,
      });
    });
  }, [filteredItems, gridItems, sortMode, fleetTick]);

  const abnormalMachines = useMemo(() => {
    void fleetTick;
    const source = summaryItems.length > 0 ? summaryItems : (page?.items ?? []);
    return source
      .filter((item) => {
        if (item.state !== "NORMAL") return true;
        const physical = getFleetMachineHealth(item.machine_id)?.physicalHealth;
        return physical && physical.status !== "NORMAL";
      })
      .sort((a, b) => {
        const sevA = SEVERITY_ORDER[a.state] ?? 0;
        const sevB = SEVERITY_ORDER[b.state] ?? 0;
        if (sevA !== sevB) return sevB - sevA;
        const scoreA = a.latest_risk_score ?? -1;
        const scoreB = b.latest_risk_score ?? -1;
        if (scoreA !== scoreB) return scoreB - scoreA;
        return a.machine_id.localeCompare(b.machine_id, undefined, {
          numeric: true,
        });
      });
  }, [summaryItems, page, fleetTick]);

  const toggleFilter = (next: FilterBucket) => {
    setFilter((current) => (current === next ? "" : next));
    setOffset(0);
  };

  function submit(event: React.FormEvent) {
    event.preventDefault();
    if (!machine.trim()) return;
    try {
      pathSegment(machine);
      open(machine);
    } catch (caught) {
      setError(caught);
    }
  }

  const nowMs = lastSyncedAt ?? Date.now();

  return (
    <>
      <div className="page-heading">
        <div>
          <p className="eyebrow">FLEET / OPERATIONS HMI</p>
          <h1>Tổng quan thiết bị</h1>
          <p className="subtitle">
            Giám sát trạng thái toàn cụm theo thời gian thực · Ưu tiên cảnh báo
            và thiết bị bất thường.
          </p>
        </div>
        <div className="heading-actions">
          <span className="sync-pill tabular-nums" aria-live="polite">
            <span className={`sync-dot ${syncing ? "is-syncing" : ""}`} />
            {syncing
              ? "Đang đồng bộ…"
              : `Cập nhật ${formatSyncTime(lastSyncedAt)}`}
          </span>
          <button
            className="button secondary"
            onClick={() => setRevision((value) => value + 1)}
          >
            <RefreshCw size={16} />
            Làm mới
          </button>
        </div>
      </div>

      {/* Row 1: 4 Clickable KPI Summary Cards */}
      <div
        className="kpi-strip"
        role="region"
        aria-label="Tóm tắt tình trạng cụm"
      >
        <button
          type="button"
          className={`kpi-card ${filter === "" ? "active" : ""}`}
          onClick={() => {
            setFilter("");
            setOffset(0);
          }}
        >
          <span className="kpi-label">TỔNG THIẾT BỊ</span>
          <strong className="kpi-value tabular-nums">
            {page ? counts.total : "—"}
          </strong>
          <small className="kpi-meta">Trong phạm vi cấp quyền</small>
        </button>

        <button
          type="button"
          className={`kpi-card kpi-good ${filter === "NORMAL" ? "active" : ""}`}
          onClick={() => toggleFilter("NORMAL")}
        >
          <span className="kpi-label">BÌNH THƯỜNG (NORMAL)</span>
          <strong className="kpi-value tabular-nums">
            {page ? counts.normal : "—"}
          </strong>
          <small className="kpi-meta">Vận hành trong ngưỡng an toàn</small>
        </button>

        <button
          type="button"
          className={`kpi-card kpi-warn ${filter === "ATTENTION" ? "active" : ""}`}
          onClick={() => toggleFilter("ATTENTION")}
        >
          <span className="kpi-label">CẦN CHÚ Ý (WATCH / HIGH / CRIT)</span>
          <strong className="kpi-value tabular-nums">
            {page ? counts.attention : "—"}
          </strong>
          <small className="kpi-meta">
            {counts.byState.CRITICAL} Critical · {counts.byState.HIGH} High ·{" "}
            {counts.byState.WATCH} Watch
          </small>
        </button>

        <button
          type="button"
          className={`kpi-card kpi-issue ${filter === "DATA_ISSUE" ? "active" : ""}`}
          onClick={() => toggleFilter("DATA_ISSUE")}
        >
          <span className="kpi-label">LỖI / MẤT DỮ LIỆU</span>
          <strong className="kpi-value tabular-nums">
            {page ? counts.dataIssue : "—"}
          </strong>
          <small className="kpi-meta">
            {counts.byState.INVALID} Invalid · {counts.byState.UNKNOWN} Unknown
          </small>
        </button>
      </div>

      {degradedCount > 0 && (
        <div className="notice warn degraded-banner" role="status">
          <div className="degraded-banner-content">
            <AlertTriangle size={16} />
            <span>
              Nhánh suy luận AI đang gián đoạn hoặc trễ trên {degradedCount}{" "}
              thiết bị. Bộ lọc Physical Guardrails từ luồng Telemetry vẫn đang
              hoạt động độc lập.
            </span>
          </div>
        </div>
      )}

      <ErrorNotice
        error={error}
        retry={() => setRevision((value) => value + 1)}
      />

      {/* Row 2: Operations Status Grid / Table Panel */}
      <section className="panel fleet-panel">
        <div className="fleet-panel-header">
          <div>
            <h2>Trạng thái toàn cụm</h2>
            <p className="panel-sub">
              {activeView === "grid"
                ? "Vị trí từng máy cố định theo mã thiết bị · Click vào ô để xem chi tiết"
                : "Danh sách chi tiết kèm ngưỡng vật lý và mức độ rủi ro AI"}
            </p>
          </div>
          <div className="fleet-toolbar">
            <form className="quick-open-compact" onSubmit={submit}>
              <label className="sr-only" htmlFor="machine-id">
                ID máy
              </label>
              <div className="compact-search-box">
                <Search size={15} />
                <input
                  id="machine-id"
                  value={machine}
                  onChange={(event) => {
                    setMachine(event.target.value);
                    setSearchQuery(event.target.value);
                  }}
                  placeholder="Tìm hoặc mở M-001…"
                />
              </div>
              <button className="button small primary" type="submit">
                Mở thiết bị
                <ArrowRight size={14} />
              </button>
            </form>

            {activeView === "table" && (
              <label className="compact-select-label">
                <span>Sắp xếp</span>
                <select
                  aria-label="Chế độ sắp xếp"
                  value={sortMode}
                  onChange={(event) =>
                    setSortMode(event.target.value as SortMode)
                  }
                >
                  <option value="fallback">
                    AI Risk &amp; Physical Guardrail (Fallback)
                  </option>
                  <option value="default">Theo mã thiết bị (Mặc định)</option>
                </select>
              </label>
            )}

            <label className="compact-select-label">
              <span>Trạng thái</span>
              <select
                aria-label="Lọc trạng thái"
                value={filter}
                onChange={(event) => {
                  setFilter(event.target.value as FilterBucket);
                  setOffset(0);
                }}
              >
                <option value="">Tất cả trạng thái</option>
                <option value="NORMAL">NORMAL</option>
                <option value="WATCH">WATCH</option>
                <option value="HIGH">HIGH</option>
                <option value="CRITICAL">CRITICAL</option>
                <option value="ATTENTION">WATCH + HIGH + CRITICAL</option>
                <option value="INVALID">INVALID</option>
                <option value="UNKNOWN">UNKNOWN</option>
                <option value="DATA_ISSUE">INVALID + UNKNOWN</option>
              </select>
            </label>

            <div
              className="view-toggle"
              role="group"
              aria-label="Chế độ hiển thị"
            >
              <button
                type="button"
                className={activeView === "grid" ? "active" : ""}
                onClick={() => setView("grid")}
              >
                <LayoutGrid size={14} />
                Lưới trạng thái
              </button>
              <button
                type="button"
                className={activeView === "table" ? "active" : ""}
                onClick={() => setView("table")}
              >
                <List size={14} />
                Danh sách bảng
              </button>
            </div>
          </div>
        </div>

        {/* Explicit 6-Color Legend */}
        <div
          className="state-legend"
          role="list"
          aria-label="Chú giải màu trạng thái"
        >
          {STATE_LEGEND.map((item) => {
            const count = counts.byState[item.state];
            const isSelected = filter === item.state;
            return (
              <button
                key={item.state}
                type="button"
                role="listitem"
                className={`legend-pill ${stateCssClass(item.state)} ${isSelected ? "selected" : ""}`}
                onClick={() => toggleFilter(item.state)}
                title={`Lọc theo trạng thái ${item.state} (${item.hint})`}
              >
                <span className="legend-swatch" />
                <strong>{item.label}</strong>
                <span>{item.hint}</span>
                {page && <em className="tabular-nums">{count}</em>}
              </button>
            );
          })}
        </div>

        {activeView === "grid" ? (
          <div className="status-grid-wrap">
            {gridItems.length > 0 && (
              <div className="status-grid">
                {gridItems.map((value) => {
                  const health = getFleetMachineHealth(value.machine_id);
                  const physical = health?.physicalHealth;
                  const riskPct =
                    value.latest_risk_score === null
                      ? value.state === "INVALID"
                        ? "INVALID"
                        : value.state === "UNKNOWN"
                          ? "UNKNOWN"
                          : "—"
                      : `${(value.latest_risk_score * 100).toFixed(0)}%`;
                  const hasPhysicalIssue =
                    physical && physical.status !== "NORMAL";
                  const tooltip = [
                    `${value.machine_id} · ${value.display_name}`,
                    `Trạng thái: ${value.state} (${value.data_status ?? "Chưa có DQ"})`,
                    value.latest_risk_score !== null
                      ? `Xác suất lỗi: ${(value.latest_risk_score * 100).toFixed(1)}%`
                      : "Chưa có prediction hợp lệ",
                    value.active_alert_count > 0
                      ? `Cảnh báo đang mở: ${value.active_alert_count}`
                      : null,
                    physical?.triggeredReasons.length
                      ? `Physical Guardrail: ${physical.triggeredReasons.join("; ")}`
                      : null,
                    `Lần nhận: ${date(value.last_seen_at)}`,
                  ]
                    .filter(Boolean)
                    .join("\n");

                  return (
                    <a
                      key={value.machine_id}
                      className={`machine-tile ${stateCssClass(value.state)}`}
                      href={"/machines/" + pathSegment(value.machine_id)}
                      aria-label={"Xem " + value.machine_id}
                      title={tooltip}
                      onClick={(event) => {
                        if (!event.metaKey && !event.ctrlKey) {
                          event.preventDefault();
                          open(value.machine_id);
                        }
                      }}
                    >
                      <div className="tile-top">
                        <span className="tile-dot" />
                        <span className="tile-id tabular-nums">
                          {value.machine_id}
                        </span>
                        {value.active_alert_count > 0 && (
                          <span
                            className="tile-alert-badge tabular-nums"
                            title={`${value.active_alert_count} cảnh báo đang mở`}
                          >
                            {value.active_alert_count}
                          </span>
                        )}
                      </div>
                      <div className="tile-bottom">
                        <span className="tile-metric tabular-nums">
                          {riskPct}
                        </span>
                        {hasPhysicalIssue && (
                          <span
                            className={`tile-guardrail ${physical.status === "CRITICAL" ? "is-crit" : "is-warn"}`}
                            title={physical.primaryBadge}
                          >
                            PG
                          </span>
                        )}
                      </div>
                    </a>
                  );
                })}
              </div>
            )}
          </div>
        ) : (
          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  <th>Thiết bị</th>
                  <th>Trạng thái</th>
                  <th>Physical Guardrail</th>
                  <th>Risk score</th>
                  <th>Active alerts</th>
                  <th>Lần nhận gần nhất</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {tableItems.map((value) => {
                  const health = getFleetMachineHealth(value.machine_id);
                  const physical = health?.physicalHealth;
                  const tone =
                    physical?.status === "CRITICAL"
                      ? "bad"
                      : physical?.status === "WARNING"
                        ? "warn"
                        : physical?.status === "NORMAL"
                          ? "good"
                          : "neutral";
                  return (
                    <tr key={value.machine_id}>
                      <td>
                        <strong>{value.display_name}</strong>
                        <code>{value.machine_id}</code>
                      </td>
                      <td>
                        <Badge value={value.state} />
                        <small>
                          {value.data_status ?? "Chưa có kết quả DQ"}
                        </small>
                      </td>
                      <td>
                        <span
                          className={`badge ${tone}`}
                          title={
                            physical?.triggeredReasons.length
                              ? physical.triggeredReasons.join(" · ")
                              : "Các chỉ số vật lý trong ngưỡng an toàn"
                          }
                        >
                          <span className="dot" />
                          {physical ? physical.primaryBadge : "Chờ telemetry"}
                        </span>
                        {physical && physical.triggeredReasons.length > 0 && (
                          <small>{physical.triggeredReasons[0]}</small>
                        )}
                      </td>
                      <td className="tabular-nums">
                        {value.latest_risk_score === null
                          ? "—"
                          : value.latest_risk_score.toFixed(2)}
                      </td>
                      <td className="tabular-nums">
                        {value.active_alert_count}
                      </td>
                      <td className="tabular-nums">
                        {date(value.last_seen_at)}
                      </td>
                      <td>
                        <a
                          className="table-link"
                          href={"/machines/" + pathSegment(value.machine_id)}
                          aria-label={"Xem " + value.machine_id}
                          onClick={(event) => {
                            if (!event.metaKey && !event.ctrlKey) {
                              event.preventDefault();
                              open(value.machine_id);
                            }
                          }}
                        >
                          Xem
                          <ArrowRight size={15} />
                        </a>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}

        {loading && page === null && (
          <div className="empty" role="status">
            Đang tải danh sách thiết bị…
          </div>
        )}
        {!loading && !error && page && gridItems.length === 0 && (
          <div className="empty">Không có thiết bị khớp bộ lọc.</div>
        )}
        <div className="pagination">
          <span className="tabular-nums">
            {page
              ? `${gridItems.length}/${page.total} thiết bị hiển thị · Trang ${Math.floor(offset / 50) + 1}`
              : "Chưa có snapshot danh sách"}
          </span>
          <div>
            <button
              className="button small secondary"
              disabled={loading || offset === 0}
              onClick={() => setOffset((value) => Math.max(0, value - 50))}
            >
              Trước
            </button>
            <button
              className="button small secondary"
              disabled={loading || !page || offset + 50 >= page.total}
              onClick={() => setOffset((value) => value + 50)}
            >
              Sau
            </button>
          </div>
        </div>
      </section>

      {/* Row 3: 2-Column Management-by-Exception Focus */}
      <section className="exception-grid" aria-label="Tâm điểm cần xử lý">
        <div className="panel exception-panel">
          <div className="panel-heading">
            <div>
              <p className="eyebrow">ANOMALIES / BẤT THƯỜNG</p>
              <h2>
                <ShieldAlert size={16} className="inline-icon" />
                Máy đang bất thường
              </h2>
            </div>
            <span className="count-pill tabular-nums">
              {abnormalMachines.length} thiết bị
            </span>
          </div>
          {abnormalMachines.length === 0 ? (
            <div className="exception-calm">
              <CheckCircle2 size={18} />
              <span>Toàn bộ thiết bị đang vận hành ổn định.</span>
            </div>
          ) : (
            <ul className="exception-list">
              {abnormalMachines.slice(0, 6).map((item) => {
                const physical = getFleetMachineHealth(
                  item.machine_id,
                )?.physicalHealth;
                const reasonText = physical?.triggeredReasons.length
                  ? physical.triggeredReasons[0]
                  : item.state === "INVALID"
                    ? "Telemetry không đạt kiểm tra chất lượng (DQ)"
                    : item.state === "UNKNOWN"
                      ? "Chưa có hoặc mất tín hiệu kết luận AI"
                      : item.latest_risk_score !== null
                        ? `Xác suất rủi ro ${(item.latest_risk_score * 100).toFixed(1)}%`
                        : item.display_name;
                return (
                  <li key={item.machine_id}>
                    <a
                      href={"/machines/" + pathSegment(item.machine_id)}
                      aria-label={"Xử lý " + item.machine_id}
                      className="exception-row"
                      onClick={(event) => {
                        if (!event.metaKey && !event.ctrlKey) {
                          event.preventDefault();
                          open(item.machine_id);
                        }
                      }}
                    >
                      <div className="exception-main">
                        <div className="exception-title">
                          <strong className="tabular-nums">
                            {item.machine_id}
                          </strong>
                          <Badge value={item.state} />
                          {item.active_alert_count > 0 && (
                            <span className="mini-alert-pill tabular-nums">
                              {item.active_alert_count} alert
                            </span>
                          )}
                        </div>
                        <small>{reasonText}</small>
                      </div>
                      <span className="exception-meta tabular-nums">
                        {item.latest_risk_score !== null
                          ? `${(item.latest_risk_score * 100).toFixed(0)}%`
                          : age(item.last_seen_at, nowMs)}
                        <ArrowRight size={14} />
                      </span>
                    </a>
                  </li>
                );
              })}
            </ul>
          )}
        </div>

        <div className="panel exception-panel">
          <div className="panel-heading">
            <div>
              <p className="eyebrow">OPEN ALERTS / CẢNH BÁO</p>
              <h2>
                <Bell size={16} className="inline-icon" />
                Cảnh báo đang mở
              </h2>
            </div>
            {openAlert && (
              <button
                type="button"
                className="button small secondary"
                onClick={() => openAlert(null)}
              >
                Xem tất cả
                <ArrowRight size={13} />
              </button>
            )}
          </div>
          {!openAlerts ? (
            <div className="exception-calm muted">
              <Activity size={17} />
              <span>Đang đồng bộ danh sách cảnh báo…</span>
            </div>
          ) : openAlerts.items.length === 0 ? (
            <div className="exception-calm">
              <CheckCircle2 size={18} />
              <span>Không có cảnh báo OPEN cần tiếp nhận.</span>
            </div>
          ) : (
            <ul className="exception-list">
              {openAlerts.items.slice(0, 5).map((alert) => (
                <li key={alert.alert_id}>
                  <button
                    type="button"
                    className="exception-row"
                    onClick={() => openAlert?.(alert.alert_id)}
                  >
                    <div className="exception-main">
                      <div className="exception-title">
                        <strong className="tabular-nums">
                          {alert.machine_id}
                        </strong>
                        <Badge value={alert.severity} />
                        <span className="tabular-nums risk-inline">
                          {(alert.risk_score * 100).toFixed(1)}%
                        </span>
                      </div>
                      <small>{alert.alert_id}</small>
                    </div>
                    <span className="exception-meta tabular-nums">
                      {age(alert.created_at, nowMs)}
                      <ArrowRight size={14} />
                    </span>
                  </button>
                </li>
              ))}
            </ul>
          )}
        </div>
      </section>
    </>
  );
}
