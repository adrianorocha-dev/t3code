import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import { backupDatabaseBeforeUpdate } from "./databaseBackup.ts";

const makeHome = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* fileSystem.makeTempDirectoryScoped();
  const stateDir = path.join(home, "userdata");
  yield* fileSystem.makeDirectory(stateDir);
  return { fileSystem, path, stateDir, backupDir: path.join(home, "desktop-update-backup") };
});

describe("backupDatabaseBeforeUpdate", () => {
  it.effect("replaces the old backup, leaving no files of it behind", () =>
    Effect.gen(function* () {
      const { fileSystem, path, stateDir, backupDir } = yield* makeHome;
      const database = path.join(stateDir, "statev2.sqlite");
      yield* fileSystem.writeFileString(database, "old");
      yield* fileSystem.writeFileString(`${database}-wal`, "old wal");
      yield* backupDatabaseBeforeUpdate({ stateDir, backupDir });
      assert.sameMembers(yield* fileSystem.readDirectory(backupDir), [
        "statev2.sqlite",
        "statev2.sqlite-wal",
      ]);

      yield* fileSystem.writeFileString(database, "new");
      yield* fileSystem.remove(`${database}-wal`);
      yield* backupDatabaseBeforeUpdate({ stateDir, backupDir });
      assert.deepEqual(yield* fileSystem.readDirectory(backupDir), ["statev2.sqlite"]);
      assert.equal(yield* fileSystem.readFileString(path.join(backupDir, "statev2.sqlite")), "new");
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("keeps the old backup when the new one fails", () =>
    Effect.gen(function* () {
      const { fileSystem, path, stateDir, backupDir } = yield* makeHome;
      const database = path.join(stateDir, "statev2.sqlite");
      yield* fileSystem.writeFileString(database, "old");
      yield* backupDatabaseBeforeUpdate({ stateDir, backupDir });

      yield* fileSystem.makeDirectory(`${database}-wal`);
      const error = yield* backupDatabaseBeforeUpdate({ stateDir, backupDir }).pipe(Effect.flip);
      assert.equal(error._tag, "DatabaseBackupError");
      assert.equal(yield* fileSystem.readFileString(path.join(backupDir, "statev2.sqlite")), "old");
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});
