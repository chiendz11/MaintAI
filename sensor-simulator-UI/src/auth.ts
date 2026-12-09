import {
  InMemoryWebStorage,
  UserManager,
  WebStorageStateStore,
} from "oidc-client-ts";
import { ApiError } from "./api";
import type { RuntimeConfig } from "./config";

export async function createSession(config: RuntimeConfig) {
  if (config.mode === "demo" || config.auth.mode === "none")
    return {
      authMode: "none" as const,
      name: config.mode === "demo" ? "Demo Operator" : "Local Operator",
      subject: config.mode === "demo" ? "demo" : "localhost",
      authenticated: true,
      csrfToken: () => undefined,
      token: async (): Promise<string | undefined> => undefined,
      login: async () => {},
      logout: async () => {},
    };
  if (config.auth.mode === "bff") {
    const sessionUrl = config.auth.sessionUrl ?? "/auth/session";
    const loginUrl = config.auth.loginUrl ?? "/auth/login";
    const logoutUrl = config.auth.logoutUrl ?? "/auth/logout";
    const response = await fetch(sessionUrl, {
      credentials: "same-origin",
      cache: "no-store",
      redirect: "error",
    });
    if (!response.ok) throw new Error("Không thể kiểm tra phiên BFF.");
    const info = (await response.json()) as {
      authenticated?: boolean;
      name?: string;
      subject?: string;
      csrfToken?: string;
    };
    const csrf = typeof info.csrfToken === "string" ? info.csrfToken : "";
    return {
      authMode: "bff" as const,
      name:
        info.authenticated && info.name ? String(info.name) : "Chưa đăng nhập",
      subject: String(info.subject ?? "anonymous"),
      authenticated: info.authenticated === true,
      csrfToken: () => csrf || undefined,
      token: async (): Promise<string | undefined> => undefined,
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
        let target = "/";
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
  const auth = config.auth;
  const manager = new UserManager({
    authority: auth.authority,
    client_id: auth.clientId,
    redirect_uri: `${location.origin}/auth/callback`,
    response_type: "code",
    scope: auth.scope,
    extraQueryParams: auth.audience ? { audience: auth.audience } : undefined,
    automaticSilentRenew: false,
    loadUserInfo: false,
    // Tokens only live in memory. Session storage holds transient PKCE/state, never client secrets.
    userStore: new WebStorageStateStore({ store: new InMemoryWebStorage() }),
    stateStore: new WebStorageStateStore({
      store: sessionStorage,
      prefix: "maintai.simulator.oidc.",
    }),
  });
  let user = null;
  if (location.pathname === "/auth/callback") {
    try {
      user = await manager.signinRedirectCallback();
    } finally {
      history.replaceState(null, "", "/");
    }
  }
  return {
    authMode: "oidc" as const,
    name: user
      ? String(
          user.profile.name ?? user.profile.preferred_username ?? "Operator",
        )
      : "Chưa đăng nhập",
    subject: user?.profile.sub ?? "anonymous",
    authenticated: !!user && !user.expired,
    csrfToken: () => undefined,
    token: async () => {
      const current = await manager.getUser();
      if (!current || current.expired)
        throw new ApiError(401, "SESSION_EXPIRED", "Cần đăng nhập lại.");
      return current.access_token;
    },
    login: async () => {
      await manager.signinRedirect();
    },
    logout: async () => {
      await manager.removeUser();
      location.assign("/");
    },
  };
}
export type Session = Awaited<ReturnType<typeof createSession>>;
