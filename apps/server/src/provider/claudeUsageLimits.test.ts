import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import {
  claudePlanLimitReached,
  claudeRateLimitEventToUpdate,
  claudeUsageResponseToLimits,
} from "./claudeUsageLimits.ts";

const checkedAt = "2026-07-18T10:00:00.000Z";
const noNames = { overageIncluded: undefined } as const;

describe("claudeUsageResponseToLimits", () => {
  it("maps the session, weekly, and model-scoped weekly windows", () => {
    expect(
      claudeUsageResponseToLimits({
        checkedAt,
        response: {
          rate_limits_available: true,
          rate_limits: {
            five_hour: { utilization: 54, resets_at: "2026-07-18T14:39:00Z" },
            seven_day: { utilization: 18.4, resets_at: "2026-07-24T08:59:00+00:00" },
            seven_day_opus: { utilization: 3, resets_at: null },
            ...({
              model_scoped: [
                { display_name: "Fable", utilization: 73, resets_at: "2026-07-24T08:59:00Z" },
                { display_name: "Ghost", utilization: null, resets_at: null },
              ],
            } as object),
            extra_usage: {
              is_enabled: false,
              monthly_limit: null,
              used_credits: null,
              utilization: null,
            },
          },
        },
      }),
    ).toEqual({
      names: { overageIncluded: "Fable" },
      limits: {
        checkedAt,
        windows: [
          {
            id: "five_hour",
            kind: "session",
            label: "Session",
            usedPercent: 54,
            windowDurationMins: 300,
            resetsAt: "2026-07-18T14:39:00.000Z",
          },
          {
            id: "seven_day",
            kind: "weekly",
            label: "Weekly",
            usedPercent: 18.4,
            windowDurationMins: 10080,
            resetsAt: "2026-07-24T08:59:00.000Z",
          },
          {
            id: "seven_day_fable",
            kind: "weekly",
            label: "Fable",
            usedPercent: 73,
            windowDurationMins: 10080,
            resetsAt: "2026-07-24T08:59:00.000Z",
          },
        ],
      },
    });
  });

  const enterpriseResponse = {
    rate_limits_available: true,
    rate_limits: {
      five_hour: null,
      seven_day: null,
      spend: {
        enabled: true,
        used: { amount_minor: 4_631, currency: "USD", exponent: 2 },
        limit: { amount_minor: 50_000, currency: "USD", exponent: 2 },
        percent: 9,
      },
      extra_usage: {
        is_enabled: true,
        used_credits: 4_631,
        monthly_limit: 50_000,
        utilization: 9.261999999999999,
        currency: "USD",
        decimal_places: 2,
      },
    },
  };
  const monthlyWindow = {
    id: "monthly_spend",
    kind: "monthly",
    label: "Monthly spend",
    usedPercent: expect.closeTo(9.262, 10),
  };

  it("maps the captured Enterprise budget precisely, preferring spend beside rolling windows", () => {
    expect(claudeUsageResponseToLimits({ checkedAt, response: enterpriseResponse }).limits).toEqual(
      {
        checkedAt,
        windows: [monthlyWindow],
      },
    );
    const response = {
      ...enterpriseResponse,
      rate_limits: {
        ...enterpriseResponse.rate_limits,
        five_hour: { utilization: 12, resets_at: null },
        extra_usage: {
          ...enterpriseResponse.rate_limits.extra_usage,
          used_credits: 30_000,
          utilization: 60,
        },
      },
    };
    expect(claudeUsageResponseToLimits({ checkedAt, response }).limits.windows).toEqual([
      {
        id: "five_hour",
        kind: "session",
        label: "Session",
        usedPercent: 12,
        windowDurationMins: 300,
      },
      monthlyWindow,
    ]);
  });
});

describe("claudePlanLimitReached", () => {
  const nowMs = Date.parse(checkedAt);
  const at = (hours: number) => nowMs / 1000 + hours * 3_600;
  const iso = (hours: number) => DateTime.formatIso(DateTime.makeUnsafe(nowMs + hours * 3_600_000));
  // An account with extra usage on reports it as allowed long before the plan runs out.
  const event = (
    windows: Record<string, { utilization: number; resetsAt: number; status?: string }>,
    overrides: object = {},
  ) => ({
    status: "allowed" as const,
    rateLimitType: "five_hour" as const,
    resetsAt: windows.five_hour?.resetsAt ?? at(2),
    overageStatus: "allowed" as const,
    isUsingOverage: false,
    unifiedWindows: windows,
    ...overrides,
  });

  it.each([
    {
      name: "room left with extra usage merely allowed",
      info: event({
        five_hour: { utilization: 0.97, resetsAt: at(2) },
        seven_day: { utilization: 0.4, resetsAt: at(90) },
      }),
      expected: undefined,
    },
    {
      name: "session window about to run out",
      info: event({
        five_hour: { utilization: 0.98, resetsAt: at(2) },
        seven_day: { utilization: 0.4, resetsAt: at(90) },
      }),
      expected: { resetAt: iso(2), planWide: true },
    },
    {
      name: "both windows used up waits for the later reset",
      info: event({
        five_hour: { utilization: 1, resetsAt: at(2) },
        seven_day: { utilization: 0.99, resetsAt: at(90) },
      }),
      expected: { resetAt: iso(90), planWide: true },
    },
    {
      name: "only a model's own window used up",
      info: event({
        five_hour: { utilization: 0.1, resetsAt: at(2) },
        seven_day_overage_included: { utilization: 1, resetsAt: at(90) },
      }),
      expected: { resetAt: iso(90), planWide: false },
    },
    {
      name: "a stale reading whose reset has passed",
      info: event({ five_hour: { utilization: 1, resetsAt: at(-1) } }),
      expected: undefined,
    },
    {
      name: "already billing extra usage, from a CLI that sends no windows",
      info: {
        status: "rejected" as const,
        rateLimitType: "five_hour" as const,
        resetsAt: at(2),
        overageStatus: "allowed" as const,
        isUsingOverage: true,
      },
      expected: { resetAt: iso(2), planWide: true },
    },
  ])("$name", ({ info, expected }) => {
    expect(claudePlanLimitReached(info, nowMs)).toEqual(expected);
  });
});

describe("claudeRateLimitEventToUpdate", () => {
  it("scales the 0–1 utilization and epoch-second reset onto the probe's window id", () => {
    expect(
      claudeRateLimitEventToUpdate(
        {
          status: "allowed_warning",
          rateLimitType: "seven_day",
          utilization: 0.85,
          resetsAt: 1_784_000_000,
        },
        noNames,
      ),
    ).toEqual({
      windows: [
        {
          id: "seven_day",
          kind: "weekly",
          label: "Weekly",
          usedPercent: 85,
          windowDurationMins: 10080,
          resetsAt: "2026-07-14T03:33:20.000Z",
        },
      ],
    });
  });
});
