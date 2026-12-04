import { useEffect, useId, useState } from "react";
import {
  type DriftPage,
  type DriftReport,
  type M7Client,
  type Monitoring,
} from "../../api/m7-client";
import { Badge, date, Panel } from "../../shared/ui";
import { changes } from "../../realtime/alerts";

export type DriftFeatureItem = {
  feature: string;
  feature_type: "numeric" | "categorical" | string;
  score: number;
  warning_threshold: number;
  critical_threshold: number;
  status: string;
};

export type PredictionDriftInfo = {
  reference_failure_rate: number;
  current_failure_rate: number | null;
  sample_count: number;
  score: number | null;
  status: string;
  warning_threshold: number;
  critical_threshold: number;
};

export type ParsedDriftDetails = {
  totalFeatures: number;
  warningFeatures: number;
  criticalFeatures: number;
  warningThreshold: number;
  criticalThreshold: number;
  criticalGate: number;
  features: DriftFeatureItem[];
  predictionDrift: PredictionDriftInfo | null;
};

const FEATURE_LABELS: Record<string, string> = {
  product_type: "Product type",
  air_temperature_k: "Air temperature (K)",
  process_temperature_k: "Process temperature (K)",
  rotational_speed_rpm: "Rotational speed (rpm)",
  torque_nm: "Torque (Nm)",
  tool_wear_min: "Tool wear (min)",
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function asFiniteNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

export function parseDriftDetails(report: DriftReport): ParsedDriftDetails {
  const rawPolicy = isRecord(report.policy) ? report.policy : {};
  const warningThreshold = asFiniteNumber(rawPolicy.warning) ?? 0.1;
  const criticalThreshold = asFiniteNumber(rawPolicy.critical) ?? 0.2;
  const criticalGate =
    asFiniteNumber(rawPolicy.critical_if_critical_features_gte) ?? 2;

  const features: DriftFeatureItem[] = [];
  if (Array.isArray(report.features)) {
    for (const item of report.features) {
      if (!isRecord(item) || typeof item.feature !== "string") continue;
      const score = asFiniteNumber(item.score);
      if (score === null) continue;
      features.push({
        feature: item.feature,
        feature_type:
          typeof item.feature_type === "string" ? item.feature_type : "numeric",
        score,
        warning_threshold:
          asFiniteNumber(item.warning_threshold) ?? warningThreshold,
        critical_threshold:
          asFiniteNumber(item.critical_threshold) ?? criticalThreshold,
        status: typeof item.status === "string" ? item.status : "STABLE",
      });
    }
  }

  const rawSummary = isRecord(report.summary) ? report.summary : {};
  const computedCritical = features.filter(
    (f) => f.status === "CRITICAL",
  ).length;
  const computedWarning = features.filter((f) => f.status === "WARNING").length;
  const totalFeatures =
    asFiniteNumber(rawSummary.total_features) ??
    (features.length > 0 ? features.length : 6);
  const criticalFeatures =
    asFiniteNumber(rawSummary.critical_features) ?? computedCritical;
  const warningFeatures =
    asFiniteNumber(rawSummary.warning_features) ?? computedWarning;

  let predictionDrift: PredictionDriftInfo | null = null;
  if (isRecord(report.prediction_drift)) {
    const pd = report.prediction_drift;
    const refRate = asFiniteNumber(pd.reference_failure_rate);
    const curRate =
      pd.current_failure_rate === null
        ? null
        : asFiniteNumber(pd.current_failure_rate);
    const sampleCount = asFiniteNumber(pd.sample_count);
    if (refRate !== null && sampleCount !== null) {
      predictionDrift = {
        reference_failure_rate: refRate,
        current_failure_rate: curRate,
        sample_count: sampleCount,
        score: pd.score === null ? null : asFiniteNumber(pd.score),
        status: typeof pd.status === "string" ? pd.status : "STABLE",
        warning_threshold:
          asFiniteNumber(pd.warning_threshold) ?? warningThreshold,
        critical_threshold:
          asFiniteNumber(pd.critical_threshold) ?? criticalThreshold,
      };
    }
  }

  return {
    totalFeatures,
    warningFeatures,
    criticalFeatures,
    warningThreshold,
    criticalThreshold,
    criticalGate,
    features,
    predictionDrift,
  };
}

export function computePsiScale(
  features: DriftFeatureItem[],
  warningThreshold = 0.1,
  criticalThreshold = 0.2,
): { maxScale: number; warningPct: number; criticalPct: number } {
  const maxScore = features.reduce((m, f) => Math.max(m, f.score), 0);
  const maxScale = Math.min(
    1,
    Math.max(0.3, criticalThreshold * 1.25, maxScore),
  );
  return {
    maxScale,
    warningPct: Math.min(100, (warningThreshold / maxScale) * 100),
    criticalPct: Math.min(100, (criticalThreshold / maxScale) * 100),
  };
}

function psiBarTone(status: string): string {
  if (status === "CRITICAL" || status === "ERROR") return "is-critical";
  if (status === "WARNING") return "is-warning";
  if (status === "STABLE") return "is-stable";
  return "is-neutral";
}

function formatPct(rate: number | null): string {
  return rate === null ? "—" : `${(rate * 100).toFixed(2)}%`;
}

export function DriftReportModal({
  reportId,
  report,
  loading,
  error,
  onClose,
}: {
  reportId: string;
  report: DriftReport | null;
  loading: boolean;
  error: string;
  onClose: () => void;
}) {
  const titleId = useId();

  useEffect(() => {
    const previousOverflow = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") onClose();
    };
    window.addEventListener("keydown", handleKeyDown);
    return () => {
      document.body.style.overflow = previousOverflow;
      window.removeEventListener("keydown", handleKeyDown);
    };
  }, [onClose]);

  const details = report ? parseDriftDetails(report) : null;
  const scale = details
    ? computePsiScale(
        details.features,
        details.warningThreshold,
        details.criticalThreshold,
      )
    : null;
  const hasEmptyOrDegraded =
    report !== null &&
    details !== null &&
    (details.features.length === 0 ||
      report.overall_status === "INSUFFICIENT_DATA" ||
      report.overall_status === "ERROR");

  return (
    <div
      className="drift-modal-overlay"
      onClick={(event) => {
        if (event.target === event.currentTarget) onClose();
      }}
    >
      <div
        className="drift-modal"
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
      >
        <div className="drift-modal-header">
          <div className="drift-modal-heading">
            <p className="eyebrow">DRIFT REPORT</p>
            <div className="drift-modal-title-row">
              <h2 id={titleId}>{report?.report_id ?? reportId}</h2>
              {report && <Badge value={report.overall_status} />}
            </div>
            {report && (
              <div className="drift-modal-meta">
                <p>
                  Model {report.reference.model_version} · Dataset{" "}
                  {report.reference.dataset_version}
                </p>
                <p>
                  Cửa sổ {date(report.current_window.start_at)} —{" "}
                  {date(report.current_window.end_at)} ·{" "}
                  {report.current_window.sample_count} mẫu
                </p>
              </div>
            )}
          </div>
          <button
            type="button"
            className="drift-modal-close"
            aria-label="Đóng"
            title="Đóng"
            onClick={onClose}
          >
            ×
          </button>
        </div>

        <div className="drift-modal-body">
          {loading && !report && !error && (
            <p className="drift-modal-loading">Đang tải chi tiết báo cáo…</p>
          )}
          {error && (
            <div className="notice error" role="alert">
              <span>{error}</span>
            </div>
          )}

          {report && details && scale && (
            <>
              <div className="drift-summary-strip">
                <div className="drift-summary-card">
                  <span className="drift-summary-label">Trạng thái tổng</span>
                  <div className="drift-summary-value">
                    <Badge value={report.overall_status} />
                  </div>
                </div>
                <div className="drift-summary-card">
                  <span className="drift-summary-label">
                    Đặc trưng CRITICAL
                  </span>
                  <strong className="drift-summary-value">
                    {details.criticalFeatures} / {details.totalFeatures}
                  </strong>
                  <span className="drift-summary-sub">
                    Ngưỡng ≥ {details.criticalGate}
                  </span>
                </div>
                <div className="drift-summary-card">
                  <span className="drift-summary-label">Đặc trưng WARNING</span>
                  <strong className="drift-summary-value">
                    {details.warningFeatures} / {details.totalFeatures}
                  </strong>
                  <span className="drift-summary-sub">
                    Ngưỡng PSI {details.warningThreshold.toFixed(2)} /{" "}
                    {details.criticalThreshold.toFixed(2)}
                  </span>
                </div>
              </div>

              {report.reason && (
                <div className="drift-reason-box">
                  <strong>Ghi chú:</strong> {report.reason}
                </div>
              )}

              {!hasEmptyOrDegraded ? (
                <section className="drift-section">
                  <h3>Feature Drift — PSI (6 đặc trưng)</h3>
                  <div className="table-scroll">
                    <table className="drift-psi-table">
                      <thead>
                        <tr>
                          <th>Đặc trưng</th>
                          <th>Loại</th>
                          <th>Điểm PSI</th>
                          <th>Trạng thái</th>
                        </tr>
                      </thead>
                      <tbody>
                        {details.features.map((item) => {
                          const fillPct = Math.min(
                            100,
                            Math.max(0, (item.score / scale.maxScale) * 100),
                          );
                          return (
                            <tr key={item.feature}>
                              <td>
                                <span className="drift-feature-name">
                                  {FEATURE_LABELS[item.feature] ?? item.feature}
                                </span>
                                <code className="drift-feature-key">
                                  {item.feature}
                                </code>
                              </td>
                              <td>
                                <span className="drift-feature-type">
                                  {item.feature_type}
                                </span>
                              </td>
                              <td className="drift-psi-cell">
                                <div className="drift-psi-row">
                                  <span className="drift-psi-score">
                                    {item.score.toFixed(4)}
                                  </span>
                                  <div
                                    className="drift-psi-track"
                                    title={`PSI: ${item.score.toFixed(4)} (Warning ≥ ${item.warning_threshold.toFixed(2)}, Critical ≥ ${item.critical_threshold.toFixed(2)})`}
                                  >
                                    <div
                                      className={`drift-psi-fill ${psiBarTone(item.status)}`}
                                      style={{ width: `${fillPct}%` }}
                                    />
                                    <span
                                      className="drift-psi-marker is-warn"
                                      style={{ left: `${scale.warningPct}%` }}
                                      title={`Warning (${item.warning_threshold.toFixed(2)})`}
                                    />
                                    <span
                                      className="drift-psi-marker is-crit"
                                      style={{ left: `${scale.criticalPct}%` }}
                                      title={`Critical (${item.critical_threshold.toFixed(2)})`}
                                    />
                                  </div>
                                </div>
                              </td>
                              <td>
                                <Badge value={item.status} />
                              </td>
                            </tr>
                          );
                        })}
                      </tbody>
                    </table>
                  </div>
                </section>
              ) : (
                !report.reason && (
                  <div className="drift-reason-box">
                    Không đủ dữ liệu đặc trưng để hiển thị bảng PSI (
                    {report.overall_status}).
                  </div>
                )
              )}

              {details.predictionDrift && (
                <section className="drift-prediction-bar">
                  <span className="drift-prediction-title">
                    Prediction Drift
                  </span>
                  <span>
                    Tỷ lệ lỗi tham chiếu (train):{" "}
                    <strong>
                      {formatPct(
                        details.predictionDrift.reference_failure_rate,
                      )}
                    </strong>{" "}
                    → Hiện tại:{" "}
                    <strong>
                      {formatPct(details.predictionDrift.current_failure_rate)}
                    </strong>
                  </span>
                  <span>
                    PSI:{" "}
                    <strong>
                      {details.predictionDrift.score !== null
                        ? details.predictionDrift.score.toFixed(4)
                        : "—"}
                    </strong>
                  </span>
                  <Badge value={details.predictionDrift.status} />
                </section>
              )}

              <details className="drift-raw-json">
                <summary>Xem dữ liệu JSON gốc</summary>
                <pre className="evidence-json">
                  {JSON.stringify(report, null, 2)}
                </pre>
              </details>
            </>
          )}
        </div>
      </div>
    </div>
  );
}

export function MonitoringPage({ api }: { api?: M7Client }) {
  const [summary, setSummary] = useState<Monitoring | null>(null),
    [page, setPage] = useState<DriftPage | null>(null);
  const [report, setReport] = useState<DriftReport | null>(null),
    [selected, setSelected] = useState<string | null>(null);
  const [reportLoading, setReportLoading] = useState(false),
    [reportError, setReportError] = useState("");
  const [model, setModel] = useState(""),
    [status, setStatus] = useState(""),
    [cursor, setCursor] = useState<string | undefined>();
  const [error, setError] = useState(""),
    [revision, setRevision] = useState(0);
  useEffect(() => {
    const refresh = () => setRevision((v) => v + 1);
    changes.addEventListener("change", refresh);
    const timer = setInterval(refresh, 60000);
    return () => {
      changes.removeEventListener("change", refresh);
      clearInterval(timer);
    };
  }, []);
  useEffect(() => {
    if (!api) return;
    const controller = new AbortController();
    setError("");
    void api
      .summary(controller.signal)
      .then((value) => {
        if (!controller.signal.aborted) setSummary(value);
      })
      .catch(() => {
        if (!controller.signal.aborted)
          setError("Không đọc được Monitoring summary.");
      });
    void api
      .reports(
        { model_version: model, overall_status: status, cursor },
        controller.signal,
      )
      .then((value) => {
        if (!controller.signal.aborted) setPage(value);
      })
      .catch(() => {
        if (!controller.signal.aborted) {
          setPage(null);
          setError(
            "Catalog Drift chưa khả dụng hoặc phiên phân trang đã hết hạn.",
          );
        }
      });
    return () => controller.abort();
  }, [api, model, status, cursor, revision]);
  useEffect(() => {
    setReport(null);
    setReportError("");
    if (!api || !selected) {
      setReportLoading(false);
      return;
    }
    const controller = new AbortController();
    setReportLoading(true);
    void api
      .report(selected, controller.signal)
      .then((value) => {
        if (!controller.signal.aborted) {
          setReport(value);
          setReportLoading(false);
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) {
          setReportLoading(false);
          setReportError(
            "Chưa đọc được report đúng phiên bản hoặc không xác minh được checksum.",
          );
        }
      });
    return () => controller.abort();
  }, [api, selected]);
  return (
    <>
      <h1>Monitoring</h1>
      <p className="subtitle">Tình trạng dịch vụ và báo cáo Drift</p>
      {!api && <p>Monitoring chưa khả dụng trong nguồn dữ liệu này.</p>}
      {error && <p role="alert">{error}</p>}
      <button
        className="button secondary"
        onClick={() => {
          setCursor(undefined);
          setRevision((v) => v + 1);
        }}
      >
        Tải lại Monitoring
      </button>
      {summary && (
        <Panel title="Tình trạng dịch vụ" eyebrow="SERVICES">
          <p>Quan sát lúc {date(summary.observed_at)}</p>
          {Object.entries(summary.services).map(([name, service]) => (
            <p key={name}>
              {name}: <Badge value={service.status} /> {service.message}
            </p>
          ))}
          <p>
            Drift worker: <Badge value={summary.drift.worker_status} />
          </p>
          <p>
            Checkpoint thành công:{" "}
            {summary.drift.last_success_at
              ? date(summary.drift.last_success_at)
              : "Chưa có nguồn heartbeat"}
          </p>
          <p>Ngưỡng heartbeat cũ: {summary.drift.stale_after_seconds} giây</p>
          {summary.drift.latest_report && (
            <p>
              Model được cấu hình: {summary.drift.latest_report.model_version} ·
              Cửa sổ dữ liệu kết thúc:{" "}
              {date(summary.drift.latest_report.window_end_at)}
            </p>
          )}
        </Panel>
      )}
      <Panel title="Báo cáo Drift" eyebrow="CATALOG">
        <div className="alert-form">
          <label>
            Model version
            <input
              aria-label="Lọc model version"
              value={model}
              onChange={(e) => {
                setModel(e.target.value);
                setCursor(undefined);
              }}
            />
          </label>
          <label>
            Trạng thái Drift
            <select
              aria-label="Lọc trạng thái Drift"
              value={status}
              onChange={(e) => {
                setStatus(e.target.value);
                setCursor(undefined);
              }}
            >
              <option value="">Tất cả</option>
              {[
                "STABLE",
                "WARNING",
                "CRITICAL",
                "ERROR",
                "INSUFFICIENT_DATA",
              ].map((s) => (
                <option key={s}>{s}</option>
              ))}
            </select>
          </label>
        </div>
        {page && (
          <>
            <p>
              Catalog quan sát lúc {date(page.catalog_as_of)} ·{" "}
              {page.stale ? "Dữ liệu catalog cũ" : "Catalog đã đồng bộ"}
            </p>
            {!page.items.length && (
              <p>Chưa có báo cáo trong catalog đã quan sát.</p>
            )}
            <div className="table-scroll">
              <table>
                <thead>
                  <tr>
                    <th>Report</th>
                    <th>Model</th>
                    <th>Trạng thái</th>
                    <th>Tính toán</th>
                    <th />
                  </tr>
                </thead>
                <tbody>
                  {page.items.map((item) => (
                    <tr key={item.report_id}>
                      <td>{item.report_id}</td>
                      <td>{item.model_version}</td>
                      <td>
                        <Badge value={item.overall_status} />
                      </td>
                      <td>{date(item.computed_at)}</td>
                      <td>
                        <button
                          type="button"
                          className="button secondary"
                          onClick={() => setSelected(item.report_id)}
                        >
                          Xem report
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <button
              className="button secondary"
              disabled={!page.next_cursor}
              onClick={() => setCursor(page.next_cursor ?? undefined)}
            >
              Trang tiếp
            </button>
          </>
        )}
      </Panel>
      {selected && (
        <DriftReportModal
          reportId={selected}
          report={report}
          loading={reportLoading}
          error={reportError}
          onClose={() => {
            setSelected(null);
            setReport(null);
            setReportError("");
          }}
        />
      )}
    </>
  );
}
