import { expect, test } from "@playwright/test";
import { readFileSync } from "node:fs";

test("demo Alert detail supports keyboard forms on mobile", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/alerts/demo-alert-1");
  await expect(
    page.getByRole("heading", { name: "Chi tiết cảnh báo", exact: true }),
  ).toBeVisible();
  await page.getByLabel("Ghi chú thao tác").fill("Demo inspection");
  await page
    .getByRole("button", { name: "Tiếp nhận", exact: true })
    .press("Enter");
  await expect(
    page.getByRole("option", { name: "Bắt đầu xử lý", exact: true }),
  ).toBeAttached();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  ).toBe(true);
});

test("built UI works under the production Nginx content security policy", async ({
  page,
}) => {
  const config = readFileSync("nginx.conf", "utf8");
  const policy = /add_header Content-Security-Policy "([^"]+)"/.exec(
    config,
  )![1];
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/*", async (route) => {
    const response = await route.fetch();
    await route.fulfill({
      response,
      headers: { ...response.headers(), "content-security-policy": policy },
    });
  });
  await page.goto("/machines/M-001");
  await expect(
    page.getByRole("heading", { name: "Latest Processing" }),
  ).toBeVisible();
  expect(errors).toEqual([]);
});

test("demo Fleet opens independent telemetry prediction and processing panels", async ({
  page,
}, testInfo) => {
  await page.goto("/machines");
  await expect(
    page.getByText("Dữ liệu mô phỏng", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("heading", { name: "Tổng quan thiết bị" }),
  ).toBeVisible();
  await expect(
    page.getByRole("list", { name: "Chú giải màu trạng thái" }),
  ).toBeVisible();
  await page.getByRole("link", { name: "Xem M-001" }).click();
  await expect(
    page.getByRole("heading", { name: "Live Telemetry" }),
  ).toBeVisible();
  await expect(
    page.getByRole("heading", { name: "Latest Valid Prediction" }),
  ).toBeVisible();
  await expect(
    page.getByRole("heading", { name: "Latest Processing" }),
  ).toBeVisible();
  await expect(page.getByText("demo-model", { exact: true })).toBeVisible();
  await expect(page.getByText("CONNECTED", { exact: true })).toBeVisible();
  await page.screenshot({
    path: testInfo.outputPath("machine-desktop.png"),
    fullPage: true,
  });
});

test("direct machine input and encoded deep links work without a Fleet selection", async ({
  page,
}) => {
  await page.goto("/machines");
  await page.getByLabel("ID máy").fill("M-002");
  await page.getByRole("button", { name: "Mở thiết bị" }).click();
  await expect(page).toHaveURL(/\/machines\/M-002$/);
  await page.reload();
  await expect(
    page.getByRole("heading", { name: "Live Telemetry" }),
  ).toBeVisible();
  await expect(page.getByText("demo-model", { exact: true })).toBeVisible();
});

test("missing machine is an error, never a fake normal snapshot", async ({
  page,
}) => {
  await page.goto("/machines/missing");
  await expect(page.getByRole("alert")).toContainText("Không tìm thấy máy");
  await expect(page.getByText("demo-model", { exact: true })).toHaveCount(0);
});

test("mobile keeps source labels readable without horizontal viewport overflow", async ({
  page,
}, testInfo) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/machines/M-001");
  await expect(
    page.getByRole("heading", { name: "Latest Processing" }),
  ).toBeVisible();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  ).toBe(true);
  await page.screenshot({
    path: testInfo.outputPath("machine-mobile.png"),
    fullPage: true,
  });
});

test("Physical Guardrails and click-to-plot Feature Trends work in Fleet and Machine views", async ({
  page,
}) => {
  await page.goto("/machines");
  await page.getByRole("button", { name: "Danh sách bảng" }).click();
  await expect(
    page.getByRole("columnheader", { name: "Physical Guardrail" }),
  ).toBeVisible();
  await expect(page.getByLabel("Chế độ sắp xếp")).toHaveValue("fallback");
  await page.getByRole("link", { name: "Xem M-001" }).click();
  await expect(page.getByText("Temp Delta (ΔT)")).toBeVisible();
  await expect(page.getByText("Est. Power (P)")).toBeVisible();
  await expect(
    page.getByRole("heading", {
      name: "Physical Feature Trends (Raw Telemetry + Live Stream)",
    }),
  ).toBeVisible();
  await page.getByRole("button", { name: "📈 View Trend" }).first().click();
  await expect(page.getByRole("button", { name: "Air Temp (K)" })).toHaveClass(
    /active/,
  );
  await expect(
    page.getByRole("img", { name: "Xu hướng vật lý M6 + Live SSE" }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Temp Delta (K)" }).click();
  await expect(
    page.getByRole("button", { name: "Temp Delta (K)" }),
  ).toHaveClass(/active/);
  await page.getByRole("button", { name: "Est. Power (W)" }).click();
  await expect(
    page.getByRole("button", { name: "Est. Power (W)" }),
  ).toHaveClass(/active/);
  await page.getByRole("button", { name: "Stacked Overview (All)" }).click();
  await expect(
    page.getByRole("button", { name: "Stacked Overview (All)" }),
  ).toHaveClass(/active/);
});
