import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import type { DriftReport } from "../../src/api/m7-client";
import {
  computePsiScale,
  DriftReportModal,
  parseDriftDetails,
} from "../../src/features/monitoring/MonitoringPage";

function makeFullDriftReport(
  overrides: Partial<DriftReport> = {},
): DriftReport {
  return {
    schema_version: "1.0.0",
    report_id: "drift_20261203T040000Z_logreg",
    computed_at: "2026-12-03T04:00:05Z",
    detector_version: "drift-worker-1.0.0",
    reference: {
      model_version: "logreg-baseline-v0",
      dataset_version: "ai4i2020-local-demo-v1",
    },
    current_window: {
      start_at: "2026-12-03T03:00:00Z",
      end_at: "2026-12-03T04:00:00Z",
      sample_count: 500,
    },
    overall_status: "WARNING",
    summary: {
      total_features: 6,
      warning_features: 1,
      critical_features: 1,
    },
    features: [
      {
        feature: "product_type",
        feature_type: "categorical",
        metric: "PSI",
        score: 0.0123,
        warning_threshold: 0.1,
        critical_threshold: 0.2,
        status: "STABLE",
      },
      {
        feature: "air_temperature_k",
        feature_type: "numeric",
        metric: "PSI",
        score: 0.1456,
        warning_threshold: 0.1,
        critical_threshold: 0.2,
        status: "WARNING",
      },
      {
        feature: "process_temperature_k",
        feature_type: "numeric",
        metric: "PSI",
        score: 0.2891,
        warning_threshold: 0.1,
        critical_threshold: 0.2,
        status: "CRITICAL",
      },
      {
        feature: "rotational_speed_rpm",
        feature_type: "numeric",
        metric: "PSI",
        score: 0.0345,
        warning_threshold: 0.1,
        critical_threshold: 0.2,
        status: "STABLE",
      },
      {
        feature: "torque_nm",
        feature_type: "numeric",
        metric: "PSI",
        score: 0.045,
        warning_threshold: 0.1,
        critical_threshold: 0.2,
        status: "STABLE",
      },
      {
        feature: "tool_wear_min",
        feature_type: "numeric",
        metric: "PSI",
        score: 0.02,
        warning_threshold: 0.1,
        critical_threshold: 0.2,
        status: "STABLE",
      },
    ],
    prediction_drift: {
      reference_failure_rate: 0.0339,
      current_failure_rate: 0.072,
      sample_count: 500,
      score: 0.0875,
      metric: "PSI",
      status: "STABLE",
      warning_threshold: 0.1,
      critical_threshold: 0.2,
    },
    reason: null,
    policy: {
      version: "drift-policy-1.0.0",
      warning: 0.1,
      critical: 0.2,
      critical_if_critical_features_gte: 2,
      warning_if_warning_features_gte: 1,
    },
    ...overrides,
  };
}

describe("MonitoringPage DriftReportModal", () => {
  it("renders accessible modal with summary strip, 6-feature PSI table, prediction drift, and collapsed raw JSON", () => {
    const report = makeFullDriftReport();
    const html = renderToStaticMarkup(
      createElement(DriftReportModal, {
        reportId: report.report_id,
        report,
        loading: false,
        error: "",
        onClose: () => {},
      }),
    );

    expect(html).toContain('role="dialog"');
    expect(html).toContain('aria-modal="true"');
    expect(html).toContain('aria-labelledby="');
    expect(html).toContain("drift_20261203T040000Z_logreg");
    expect(html).toContain("Model logreg-baseline-v0");
    expect(html).toContain("Dataset ai4i2020-local-demo-v1");
    expect(html).toContain("500 mẫu");

    expect(html).toContain("Trạng thái tổng");
    expect(html).toContain("Đặc trưng CRITICAL");
    expect(html).toContain("1 / 6");
    expect(html).toContain("Ngưỡng ≥ 2");
    expect(html).toContain("Đặc trưng WARNING");
    const plain = html.replace(/<!-- -->/g, "");
    expect(plain).toContain("Ngưỡng PSI 0.10 / 0.20");

    expect(html).toContain("0.0123");
    expect(html).toContain("0.1456");
    expect(html).toContain("0.2891");
    expect(html).toContain("categorical");
    expect(html).toContain("drift-psi-fill is-stable");
    expect(html).toContain("drift-psi-fill is-warning");
    expect(html).toContain("drift-psi-fill is-critical");
    expect(html).toContain("drift-psi-marker is-warn");
    expect(html).toContain("drift-psi-marker is-crit");

    expect(html).toContain("Prediction Drift");
    expect(html).toContain("3.39%");
    expect(html).toContain("7.20%");
    expect(html).toContain("0.0875");

    expect(html).toContain('<details class="drift-raw-json">');
    expect(html).not.toContain('<details class="drift-raw-json" open');
    expect(html).toContain("<summary>Xem dữ liệu JSON gốc</summary>");
  });

  it("renders report.reason instead of an empty PSI table when INSUFFICIENT_DATA or features empty", () => {
    const report = makeFullDriftReport({
      overall_status: "INSUFFICIENT_DATA",
      summary: { total_features: 6, warning_features: 0, critical_features: 0 },
      features: [],
      prediction_drift: null,
      reason: "Window has 42 samples, below minimum_samples=200",
    });
    const html = renderToStaticMarkup(
      createElement(DriftReportModal, {
        reportId: report.report_id,
        report,
        loading: false,
        error: "",
        onClose: () => {},
      }),
    );

    expect(html).toContain("Window has 42 samples, below minimum_samples=200");
    expect(html).not.toContain('class="drift-psi-table"');
  });

  it("parses policy defaults and bounds PSI progress scale cleanly", () => {
    const parsed = parseDriftDetails(
      makeFullDriftReport({
        summary: undefined,
        policy: undefined,
        prediction_drift: null,
      }),
    );
    expect(parsed.totalFeatures).toBe(6);
    expect(parsed.criticalFeatures).toBe(1);
    expect(parsed.warningFeatures).toBe(1);
    expect(parsed.criticalGate).toBe(2);
    expect(parsed.warningThreshold).toBe(0.1);
    expect(parsed.criticalThreshold).toBe(0.2);

    const scale = computePsiScale(parsed.features, 0.1, 0.2);
    expect(scale.maxScale).toBeCloseTo(0.3, 5);
    expect(scale.warningPct).toBeCloseTo(33.333, 2);
    expect(scale.criticalPct).toBeCloseTo(66.666, 2);
  });
});
