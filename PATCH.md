# Patches in this fork

This fork is [pingdotgg/t3code](https://github.com/pingdotgg/t3code) plus the patches below. `main` mirrors upstream and holds no changes of its own. The patches live on `personal/patches`, on top of it.

This file is for the agent that brings in a new upstream version. The code shows what each patch does today. This says what it is for, so you can rebuild it when upstream has moved.

## When upstream conflicts with a patch

- Keep the behavior described here, not the exact lines. If upstream restructured the code, rebuild the patch the way upstream now does things.
- Take upstream's side on anything a patch does not mention.
- A merge without conflicts can still break a patch. Run its checks every time.
- If upstream ships its own version of a patch, stop and ask before dropping ours. List what upstream's version does not cover.
- If you cannot keep one of the rules listed under a patch, stop and say which one. Do not ship a weaker version.
- When a patch changes, update its section in the same commit.
- Keep one commit per patch, with the same title. Fix a patch by amending its commit, not by adding another.

## Pause at the plan limit

### Why

Agents run overnight on a Claude plan that has extra usage turned on. Claude does not refuse requests at the plan limit on such an account. It keeps working and bills credits. Overnight runs should wait for the normal reset and then carry on, without spending credits. A few important threads are worth paying for, so those can be let through one at a time.

Upstream already pauses and resumes threads when Claude _refuses_ a request at the limit. It has nothing for accounts where Claude keeps going, and that is the gap this fills.

### What it does

- **Stop at plan limit** is a switch on each Claude provider instance, off by default. While it is on, threads on that instance stop when the plan is used up and show as **Limited**.
- Upstream's **Resume after usage limits** setting restarts them at the reset. This patch has no timer of its own.
- **Continue with extra usage** on a paused thread's limit banner lets that one thread spend, and resumes it right away. It then runs past this and later limits.
- While that is on, the thread shows **Extra usage is on** with a **Stop extra usage** button.

### Rules to keep

Detecting the limit:

- Stop at 98% of the five-hour or weekly limit, not 100%. Replies already in progress still count after the stop is sent.
- Also stop whenever Claude reports that extra usage is being billed, whatever the percentage says.
- Ignore a limit window whose reset time has passed. Otherwise an old reading stops the thread again right after it resumes.
- When several windows are used up, wait for the last one to reset.
- A limit on a single model stops the thread using that model, but does not hold back the other threads.

Stopping:

- Threads on an instance share one plan, so one thread reaching the limit also holds new prompts on the others.
- A held prompt is not lost. It is sent when the thread resumes.
- Claude's own subagents keep spending after the main reply ends, so stop them too. The thread must still count as limited, or it will not resume.
- If the user already pressed Stop, the thread stays stopped by the user and does not resume at the reset.
- Report the stop as a `usage_limit` failure that carries the reset time. Upstream's resume, snooze and banner all depend on that.
- Give it its own error code, `claude_plan_limit_stop`. The extra usage button appears only for that code, because it cannot help when Claude itself refused.

Allowing extra usage:

- It applies to one thread. Forks and delegated threads start without it, and other threads stay paused while the allowed one spends.
- It lasts until the user turns it off. Turning it off while the plan is still used up stops the running thread at once.
- There must always be a visible way to turn it off.

This is not a hard cap, and that is accepted: a reply in progress at the limit can cost a little. Do not add complexity to close that gap.

### Where it lives

- Reading the limit: `claudePlanLimitReached` in `apps/server/src/provider/claudeUsageLimits.ts`.
- Stopping, holding prompts and allowing extra usage: `apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.ts`.
- The per-thread choice: `extraUsageAllowed` on the thread, set through `thread.metadata.update`. A running session hears about it through the `provider-session.apply-extra-usage` effect.
- The switch: `stopAtPlanLimit` in `packages/contracts/src/settings.ts`.
- The buttons: `UsageLimitRecoveryBanner.tsx` on web and desktop, and `UsageLimitRecoveryCard.tsx` in both `apps/mobile` and `apps/mobile-nitro`. Text is translated in the web and mobile catalogs.
- User docs: `docs/user/providers-claude.md`.

### Checks

Use the Node version pinned in `package.json`. From `apps/server`:

```sh
vp test run src/provider/claudeUsageLimits.test.ts src/orchestration-v2/UsageLimitRecoveryWorker.test.ts
vp test run src/orchestration-v2/Adapters/ClaudeAdapter.test.ts -t "plan limit"
```

From `apps/mobile`:

```sh
vp test run src/features/threads/UsageLimitRecoveryCard.test.tsx
```

`UsageLimitRecoveryWorker.test.ts` covers the whole cycle against a fake Claude: pause, allow one thread, turn it off while it runs, resume everything at the reset. The web banner has no automated test, so look at it by hand when it changes.

### When to drop it

When upstream can pause a Claude thread before it uses extra usage, resume it at the reset, and let a single thread through.

## Nightly sync and build

### Why

The fork should follow upstream without manual work, and end up as something that can be installed. The banner buttons are part of the app, not the server, so a server package alone would not show them. That is why the Mac app is built too.

### What it does

`scripts/personal/nightly.sh` runs every night from its own clone. It:

1. Updates `main` to match upstream.
2. Moves the patches onto the newest upstream nightly that has been published. Upstream publishes one only after its own tests pass.
3. Pushes a `personal/v…` tag. That starts `.github/workflows/personal-build.yml`, which runs `scripts/personal/check.sh` and builds the Linux server and the Mac app.
4. Moves `personal/patches` on GitHub, only if the checks and the server build passed. A Mac app that fails to build stops this too. Only a shortage of Macs at GitHub does not.
5. Downloads the build to `~/t3code-builds/v<version>` and deletes the copies on GitHub. The last five builds are kept.

### When it stops

- **Exit code 10:** the patches need fixing. Resolve the conflict with the rules above, finish the rebase, then run `scripts/personal/nightly.sh --continue`.
- **Exit code 11:** a check or build failed on GitHub. If the patches caused it, amend the patch and run with `--continue`. If it was a network problem, run `gh run rerun <run> --failed`, then `--continue`.
- **Exit code 12:** everything passed, but GitHub had no free Mac for almost two hours, so the build has no Mac app yet. `personal/patches` and the server download are already updated. Run `--continue` once more, then leave it for the next night.
- If you cannot fix it while keeping every rule, stop. `personal/patches` and the last good build are untouched.

### Rules to keep

- `main` never gets a commit of its own. The workflow starts from a tag because GitHub reads the workflow file from the tagged commit, so `main` does not need it.
- Never skip, weaken or delete a check to get a build through.
- Versions use upstream's `preview` form. Those builds do not update themselves, so upstream's release cannot replace ours. `scripts/personal/version.sh` maps them to the nightly they came from.
- Builds stay private. Upstream's `TRADEMARK.md` does not allow publishing builds under the T3 Code name, so do not make GitHub releases from them.
- The nightly run never installs anything. Installing restarts the server and stops running agents, so the user does that.

### When to drop it

When there are no patches left.
