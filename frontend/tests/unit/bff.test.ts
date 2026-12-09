import { afterEach, describe, expect, it, vi } from "vitest";
import { BusinessApi } from "../../src/api/client";
import { parseConfig } from "../../src/app/config";
import { createSession } from "../../src/app/session";

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("Business UI Full BFF mode", () => {
  it("accepts live BFF runtime config without OIDC authority or clientId", () => {
    const parsed = parseConfig(
      { mode: "live", apiBaseUrl: "/api/v1", auth: { mode: "bff" } },
      "https://app.maintai.test",
    );
    expect(parsed.auth).toEqual({ mode: "bff" });
    expect(() =>
      parseConfig(
        {
          mode: "live",
          apiBaseUrl: "/api/v1",
          auth: { mode: "bff", loginUrl: "https://evil.test/login" },
        },
        "https://app.maintai.test",
      ),
    ).toThrow();
  });

  it("hydrates session via /auth/session cookie without storing tokens", async () => {
    const fetchMock = vi.fn(
      async () =>
        new Response(
          JSON.stringify({
            authenticated: true,
            name: "Operator",
            role: "TECHNICIAN",
            subject: "tech-1",
            canManage: true,
            csrfToken: "csrf-token-123456",
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
    );
    vi.stubGlobal("fetch", fetchMock);
    vi.stubGlobal("location", {
      pathname: "/machines",
      search: "?filter=ALERT",
      origin: "https://app.maintai.test",
      assign: vi.fn(),
    });

    const config = parseConfig(
      { mode: "live", apiBaseUrl: "/api/v1", auth: { mode: "bff" } },
      "https://app.maintai.test",
    );
    const session = await createSession(config);
    expect(session.authMode).toBe("bff");
    expect(session.authenticated).toBe(true);
    expect(session.canManage).toBe(true);
    expect(session.csrfToken()).toBe("csrf-token-123456");
    expect(fetchMock).toHaveBeenCalledWith("/auth/session", {
      credentials: "same-origin",
      cache: "no-store",
      redirect: "error",
    });

    await session.logout();
    expect(fetchMock).toHaveBeenLastCalledWith("/auth/logout", {
      method: "POST",
      credentials: "same-origin",
      cache: "no-store",
      headers: { "X-MaintAI-CSRF": "csrf-token-123456" },
    });
  });

  it("sends same-origin cookies and X-MaintAI-CSRF without Authorization header", async () => {
    const fetchMock = vi.fn(
      async () =>
        new Response(
          JSON.stringify({
            machine_id: "M-001",
            telemetry: null,
            latest_valid_prediction: null,
            latest_processing: null,
            as_of: "2026-12-09T00:00:00Z",
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
    );
    const unauthorized = vi.fn();
    const api = new BusinessApi(
      "/api/v1",
      async () => {
        throw new Error("token() must not be called in BFF mode");
      },
      fetchMock as unknown as typeof fetch,
      unauthorized,
      { authMode: "bff", csrfToken: () => "csrf-abc" },
    );

    await api.live("M-001", new AbortController().signal);
    const getCall = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(getCall[0]).toBe("/api/v1/machines/M-001/live");
    expect(getCall[1].credentials).toBe("same-origin");
    expect(getCall[1].headers).not.toHaveProperty("Authorization");
    expect(getCall[1].headers).not.toHaveProperty("X-MaintAI-CSRF");

    fetchMock.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          alert_id: "A-1",
          previous_status: "OPEN",
          status: "ACKNOWLEDGED",
          updated_at: "2026-12-09T00:00:00Z",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      ),
    );
    await api.action(
      "A-1",
      "ack",
      { note: "ok" },
      new AbortController().signal,
    );
    const postCall = fetchMock.mock.calls[1] as unknown as [
      string,
      RequestInit,
    ];
    expect(postCall[1].method).toBe("POST");
    expect(postCall[1].credentials).toBe("same-origin");
    expect(postCall[1].headers).toMatchObject({
      "X-MaintAI-CSRF": "csrf-abc",
      "Content-Type": "application/json",
    });
    expect(postCall[1].headers).not.toHaveProperty("Authorization");

    fetchMock.mockResolvedValueOnce(new Response("", { status: 401 }));
    await expect(
      api.fleet("", 0, new AbortController().signal),
    ).rejects.toThrow();
    expect(unauthorized).toHaveBeenCalledTimes(1);
  });
});
