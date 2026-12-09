export type RuntimeConfig = {
  mode: "demo" | "live";
  apiBaseUrl: string;
  freshMs: number;
  staleMs: number;
  auth?:
    | {
        mode: "bff";
        sessionUrl?: string;
        loginUrl?: string;
        logoutUrl?: string;
      }
    | {
        mode?: "oidc";
        authority: string;
        clientId: string;
        scope: string;
        audience?: string;
        rolesClaim?: string;
      };
};
function assertSameOriginPath(value: string, label: string): string {
  if (
    typeof value !== "string" ||
    !value.startsWith("/") ||
    value.startsWith("//") ||
    /[?#\\]/.test(value)
  )
    throw new Error(`${label} phải dùng đường dẫn cùng origin.`);
  return value;
}
export function parseConfig(value: unknown, origin: string): RuntimeConfig {
  if (!value || typeof value !== "object")
    throw new Error("Thiếu cấu hình giao diện.");
  const config = value as RuntimeConfig;
  if (!["demo", "live"].includes(config.mode))
    throw new Error("Cần chọn rõ chế độ demo hoặc live.");
  const api = assertSameOriginPath(
    config.apiBaseUrl ?? "/api/v1",
    "Business API",
  );
  const freshMs = config.freshMs ?? 2000,
    staleMs = config.staleMs ?? 5000;
  if (
    !Number.isInteger(freshMs) ||
    !Number.isInteger(staleMs) ||
    freshMs <= 0 ||
    staleMs < freshMs ||
    staleMs > 300000
  )
    throw new Error("Ngưỡng freshness không hợp lệ.");
  if (config.mode === "live") {
    const auth = config.auth;
    if (auth && auth.mode === "bff") {
      assertSameOriginPath(auth.sessionUrl ?? "/auth/session", "BFF session");
      assertSameOriginPath(auth.loginUrl ?? "/auth/login", "BFF login");
      assertSameOriginPath(auth.logoutUrl ?? "/auth/logout", "BFF logout");
    } else {
      if (
        !auth ||
        typeof auth.authority !== "string" ||
        typeof auth.clientId !== "string" ||
        !auth.clientId.trim() ||
        !auth.scope?.split(" ").includes("openid")
      )
        throw new Error("Live cần cấu hình OIDC hoặc BFF.");
      const url = new URL(auth.authority),
        local =
          ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname) &&
          ["localhost", "127.0.0.1", "[::1]"].includes(
            new URL(origin).hostname,
          );
      if (
        url.username ||
        url.password ||
        url.search ||
        url.hash ||
        (url.protocol !== "https:" && !(url.protocol === "http:" && local))
      )
        throw new Error(
          "OIDC phải dùng HTTPS, hoặc HTTP loopback trong local test.",
        );
    }
  }
  return { ...config, apiBaseUrl: api.replace(/\/$/, ""), freshMs, staleMs };
}
export async function loadConfig(): Promise<RuntimeConfig> {
  const response = await fetch("/runtime-config.json", {
    cache: "no-store",
    redirect: "error",
  });
  if (!response.ok) throw new Error("Không đọc được cấu hình giao diện.");
  return parseConfig(await response.json(), location.origin);
}
