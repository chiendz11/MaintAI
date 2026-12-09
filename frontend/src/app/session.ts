import {
  InMemoryWebStorage,
  UserManager,
  WebStorageStateStore,
} from "oidc-client-ts";
import { ApiError } from "../api/client";
import type { RuntimeConfig } from "./config";

export async function createSession(config: RuntimeConfig) {
  if (config.mode === "demo")
    return {
      authMode: "demo" as const,
      authenticated: true,
      name: "Demo Viewer",
      role: "TECHNICIAN",
      subject: "demo-technician",
      canManage: true,
      csrfToken: () => undefined,
      token: async () => "",
      login: async () => {},
      logout: async () => {
        location.assign("/machines");
      },
    };
  if (config.auth?.mode === "bff") {
    const sessionUrl = config.auth.sessionUrl ?? "/auth/session";
    const loginUrl = config.auth.loginUrl ?? "/auth/login";
    const logoutUrl = config.auth.logoutUrl ?? "/auth/logout";
    const response = await fetch(sessionUrl, {
      credentials: "same-origin",
      cache: "no-store",
      redirect: "error",
    });
    if (!response.ok) throw new Error("Không thể kiểm tra phiên đăng nhập.");
    const info = (await response.json()) as {
      authenticated?: boolean;
      name?: string;
      role?: string;
      subject?: string;
      canManage?: boolean;
      csrfToken?: string;
    };
    const csrf = typeof info.csrfToken === "string" ? info.csrfToken : "";
    return {
      authMode: "bff" as const,
      authenticated: info.authenticated === true,
      name:
        info.authenticated && info.name ? String(info.name) : "Chưa đăng nhập",
      role: String(info.role ?? "Business"),
      subject: String(info.subject ?? ""),
      canManage: info.canManage === true,
      csrfToken: () => csrf || undefined,
      token: async () => "",
      login: async () => {
        const returnTo = location.pathname + location.search;
        location.assign(
          `${loginUrl}?return_to=${encodeURIComponent(returnTo)}`,
        );
      },
      logout: async () => {
        const res = await fetch(logoutUrl, {
          method: "POST",
          credentials: "same-origin",
          cache: "no-store",
          headers: csrf ? { "X-MaintAI-CSRF": csrf } : undefined,
        });
        let target = "/machines";
        if (res.ok) {
          const payload = (await res.json().catch(() => ({}))) as {
            logoutUrl?: string;
          };
          if (typeof payload.logoutUrl === "string" && payload.logoutUrl)
            target = payload.logoutUrl;
        }
        location.assign(target);
      },
    };
  }
  const auth = config.auth!;
  const manager = new UserManager({
    authority: auth.authority,
    client_id: auth.clientId,
    redirect_uri: location.origin + "/auth/callback",
    response_type: "code",
    scope: auth.scope,
    extraQueryParams: auth.audience ? { audience: auth.audience } : undefined,
    automaticSilentRenew: false,
    loadUserInfo: false,
    userStore: new WebStorageStateStore({ store: new InMemoryWebStorage() }),
    stateStore: new WebStorageStateStore({
      store: sessionStorage,
      prefix: "maintai.business.oidc.",
    }),
  });
  let user = null;
  if (location.pathname === "/auth/callback") {
    try {
      user = await manager.signinRedirectCallback();
    } finally {
      history.replaceState(null, "", "/machines");
    }
  }
  return {
    authMode: "oidc" as const,
    authenticated: !!user && !user.expired,
    name: user
      ? String(
          user.profile.name ?? user.profile.preferred_username ?? "Người dùng",
        )
      : "Chưa đăng nhập",
    role: String(user?.profile[auth.rolesClaim ?? "roles"] ?? "Business"),
    subject: user?.profile.sub ?? "",
    canManage:
      Array.isArray(user?.profile[auth.rolesClaim ?? "roles"]) &&
      (user?.profile[auth.rolesClaim ?? "roles"] as unknown[]).some(
        (role) => role === "TECHNICIAN" || role === "ADMIN",
      ),
    csrfToken: () => undefined,
    token: async () => {
      const value = await manager.getUser();
      if (!value || value.expired) throw new ApiError(401, "SESSION_EXPIRED");
      return value.access_token;
    },
    login: async () => {
      await manager.signinRedirect();
    },
    logout: async () => {
      await manager.removeUser();
      location.assign("/machines");
    },
  };
}
export type Session = Awaited<ReturnType<typeof createSession>>;
