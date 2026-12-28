// oxlint-disable effecttsgo/node-builtin-import -- Effect's copyFile cannot ask for a copy-on-write clone.
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";

import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

const DATABASE_FILES = ["statev2.sqlite", "statev2.sqlite-wal", "statev2.sqlite-shm"] as const;

export class DatabaseBackupError extends Schema.TaggedError<DatabaseBackupError>()(
  "DatabaseBackupError",
  { cause: Schema.Defect() },
) {
  override get message(): string {
    return "Could not back up the database, so the update was not installed.";
  }
}

/**
 * Copies the database before an update replaces the app, because a newer version upgrades it in
 * place. Call it with the server stopped. Keeps one backup, and the old one until the new is whole.
 */
export const backupDatabaseBeforeUpdate = Effect.fn("desktop.updates.backupDatabase")(
  function* (input: { readonly stateDir: string; readonly backupDir: string }) {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    if (!(yield* fileSystem.exists(path.join(input.stateDir, DATABASE_FILES[0])))) return;

    const partialDir = `${input.backupDir}.partial`;
    yield* fileSystem.remove(partialDir, { recursive: true, force: true });
    yield* fileSystem.makeDirectory(partialDir, { recursive: true, mode: 0o700 });
    for (const file of DATABASE_FILES) {
      const source = path.join(input.stateDir, file);
      if (!(yield* fileSystem.exists(source))) continue;
      yield* Effect.tryPromise({
        try: () =>
          NodeFSP.copyFile(source, path.join(partialDir, file), NodeFS.constants.COPYFILE_FICLONE),
        catch: (cause) => new DatabaseBackupError({ cause }),
      });
    }
    yield* fileSystem.remove(input.backupDir, { recursive: true, force: true });
    yield* fileSystem.rename(partialDir, input.backupDir);
  },
  Effect.mapError((cause) =>
    cause._tag === "DatabaseBackupError" ? cause : new DatabaseBackupError({ cause }),
  ),
);
