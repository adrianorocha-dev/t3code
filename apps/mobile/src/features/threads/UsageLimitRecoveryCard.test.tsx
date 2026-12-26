import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { MOBILE_THEME_IDS } from "@t3tools/shared/themePalettes";
import {
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
  CLAUDE_PLAN_LIMIT_CODE,
} from "@t3tools/shared/usageLimits";
import type { ReactNode } from "react";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it, vi } from "vite-plus/test";

type ButtonProps = { label: string; disabled?: boolean; onPress: () => void };

vi.mock("react-native", () => ({
  Linking: { openURL: vi.fn() },
  Pressable: ({ children, disabled, onPress }: ButtonProps & { children: ReactNode }) => (
    <button type="button" disabled={disabled} onClick={onPress}>
      {children}
    </button>
  ),
  View: ({ children, className }: { children: ReactNode; className?: string }) => (
    <div className={className}>{children}</div>
  ),
}));
vi.mock("expo-clipboard", () => ({ setStringAsync: vi.fn() }));
vi.mock("../../components/ProviderIcon", () => ({ ProviderIcon: () => null }));
vi.mock("../../components/ui/AppText", () => ({
  AppText: ({ children, className }: { children: ReactNode; className?: string }) => (
    <span className={className}>{children}</span>
  ),
}));
vi.mock("../../components/ui/Button", () => ({
  Button: ({ label, disabled, onPress }: ButtonProps) => (
    <button type="button" disabled={disabled} onClick={onPress}>
      {label}
    </button>
  ),
}));
vi.mock("../../state/threads", () => ({ threadEnvironment: { updateMetadata: {} } }));
const updateMetadata = vi.hoisted(() => vi.fn());
vi.mock("../../state/use-atom-command", () => ({ useAtomCommand: () => updateMetadata }));

import * as AsyncResult from "effect/reactivity/AsyncResult";
import {
  getMobileThemeVariables,
  themeColorContrastRatio,
  type MobileThemeVariables,
} from "../../lib/mobileTheme";
import { UsageLimitRecoveryCard } from "./UsageLimitRecoveryCard";

const DAY_MS = 24 * 60 * 60 * 1000;

function failedThread(
  resetAt: string | null,
  lastErrorCode?: string,
  lastErrorClass = "usage_limit",
): EnvironmentThreadShell {
  return {
    id: "thread-1",
    updatedAt: new Date(0).toISOString(),
    snoozedUntil: null,
    latestRun: { runId: "run-1", completedAt: new Date(0).toISOString() },
    limitRecovery: null,
    runtime: { status: "failed", lastErrorClass, lastErrorCode, usageLimitResetAt: resetAt },
  } as unknown as EnvironmentThreadShell;
}

function themedColor(element: Element, prefix: "bg" | "text", variables: MobileThemeVariables) {
  const color = [...element.classList]
    .filter((name) => name.startsWith(`${prefix}-`))
    .map((name) => variables[`--color-${name.slice(prefix.length + 1)}` as keyof typeof variables])
    .find((value) => value !== undefined);
  if (color === undefined) throw new Error(`No ${prefix} color in "${element.className}".`);
  return color;
}

describe("UsageLimitRecoveryCard", () => {
  it.each(MOBILE_THEME_IDS)("keeps its actions readable on the card in %s", (themeId) => {
    using _timers = { [Symbol.dispose]: () => vi.useRealTimers() };
    vi.useFakeTimers({ now: 0 });
    const container = document.createElement("div");
    const root = createRoot(container);
    using _root = { [Symbol.dispose]: () => act(() => root.unmount()) };
    act(() =>
      root.render(
        <UsageLimitRecoveryCard
          thread={failedThread(new Date(DAY_MS).toISOString())}
          environmentId={"env-1" as EnvironmentId}
          onResume={null}
        />,
      ),
    );
    const labels = [...container.querySelectorAll("button > span")];
    expect(labels.map((label) => label.textContent)).toEqual([
      "Resume at reset",
      "Snooze until reset",
    ]);
    for (const appearance of ["light", "dark"] as const) {
      const variables = getMobileThemeVariables(themeId, appearance);
      const card = themedColor(container.firstElementChild!, "bg", variables);
      for (const label of labels) {
        expect(
          themeColorContrastRatio(themedColor(label, "text", variables), card),
          `${appearance}: ${label.textContent}`,
        ).toBeGreaterThanOrEqual(4.5);
      }
    }
  });

  // Older servers report ChatGPT sharing limits as provider errors and may store a reset.
  it.each([
    [CHATGPT_USAGE_LIMIT_CODE, "usage_limit", null, ["Manage usage"]],
    [CHATGPT_WORKSPACE_USAGE_LIMIT_CODE, "usage_limit", null, ["Copy request for admin"]],
    [
      CHATGPT_USAGE_LIMIT_CODE,
      "usage_limit",
      new Date(DAY_MS).toISOString(),
      ["Manage usage", "Resume at reset", "Snooze until reset"],
    ],
  ])("shows one ChatGPT notice for %s (%s, reset %s)", (code, errorClass, resetAt, actions) => {
    using _timers = { [Symbol.dispose]: () => vi.useRealTimers() };
    vi.useFakeTimers({ now: 0 });
    const container = document.createElement("div");
    const root = createRoot(container);
    using _root = { [Symbol.dispose]: () => act(() => root.unmount()) };
    act(() =>
      root.render(
        <UsageLimitRecoveryCard
          thread={failedThread(resetAt, code, errorClass)}
          environmentId={"env-1" as EnvironmentId}
          onResume={null}
        />,
      ),
    );
    expect(container.textContent).toContain("ChatGPT usage limit reached");
    expect(container.textContent).not.toContain("did not report a reset time");
    expect([...container.querySelectorAll("button")].map((button) => button.textContent)).toEqual(
      actions,
    );
  });

  it("allows extra usage before it resumes a thread paused at the Claude plan limit", async () => {
    using _timers = { [Symbol.dispose]: () => vi.useRealTimers() };
    vi.useFakeTimers({ now: 0 });
    const calls: Array<unknown> = [];
    updateMetadata.mockImplementation(async (request: { input: unknown }) => {
      calls.push(request.input);
      return AsyncResult.success(undefined);
    });
    const container = document.createElement("div");
    const root = createRoot(container);
    using _root = { [Symbol.dispose]: () => act(() => root.unmount()) };
    const render = (thread: EnvironmentThreadShell) =>
      act(() =>
        root.render(
          <UsageLimitRecoveryCard
            thread={thread}
            environmentId={"env-1" as EnvironmentId}
            onResume={async () => void calls.push("resume")}
          />,
        ),
      );
    const press = (label: string) =>
      act(async () =>
        [...container.querySelectorAll("button")]
          .find((button) => button.textContent === label)!
          .click(),
      );
    const paused = failedThread(new Date(DAY_MS).toISOString(), CLAUDE_PLAN_LIMIT_CODE);
    render(paused);
    await press("Continue with extra usage");
    expect(calls).toEqual([{ threadId: "thread-1", extraUsageAllowed: true }, "resume"]);

    render({
      ...paused,
      extraUsageAllowed: true,
      runtime: { ...paused.runtime!, status: "running" },
    });
    expect(container.textContent).toContain("Extra usage is on");
    await press("Stop extra usage");
    expect(calls.at(-1)).toEqual({ threadId: "thread-1", extraUsageAllowed: false });
  });
});
