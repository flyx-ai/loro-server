import type { Frontiers, LoroDoc, Subscription } from "loro-crdt";

function rtop<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    request.onerror = (event) =>
      reject(new Error((event.target as unknown as { error: string }).error));
    request.onsuccess = (event) =>
      resolve((event.target as unknown as { result: T }).result);
  });
}

const customStoreName = "custom";
const updatesStoreName = "updates";
const PREFERRED_TRIM_SIZE = 512;

function iterateOnRequest(
  request: IDBRequest<IDBCursor | null>,
  f: (cursor: IDBCursor) => boolean,
) {
  return new Promise<void>((resolve, reject) => {
    request.onerror = (event) =>
      reject(new Error((event.target as unknown as { error: string }).error));
    request.onsuccess = (event) => {
      const cursor = (
        event.target as unknown as {
          result: IDBCursor | null;
        }
      ).result;
      if (cursor === null || f(cursor) === false) {
        return resolve();
      }
      cursor.continue();
    };
  });
}

function getLastKey(store: IDBObjectStore): Promise<IDBValidKey> {
  return new Promise<IDBValidKey>((resolve) => {
    iterateOnRequest(store.openKeyCursor(null, "prev"), (cursor) => {
      resolve(cursor.key);
      return false;
    });
  });
}

async function fetchUpdates(
  idbPersistence: IndexedDBPersistence,
  afterApplyUpdatesCallback?: (
    updatesStore: IDBObjectStore,
  ) => Promise<void> | void,
): Promise<IDBObjectStore> {
  if (idbPersistence._db === null) {
    throw new Error("Database is not initialized");
  }
  const transaction = idbPersistence._db.transaction([updatesStoreName]);
  const updatesStore = transaction.objectStore(updatesStoreName);
  const updates = await rtop(
    updatesStore.getAll(IDBKeyRange.lowerBound(idbPersistence._dbref, false)),
  );
  if (!idbPersistence._destroyed) {
    idbPersistence.doc.importBatch(updates);
    await afterApplyUpdatesCallback?.(updatesStore);
  }
  const lastKey = await getLastKey(updatesStore);
  idbPersistence._dbref = (lastKey as number) + 1;
  await rtop(updatesStore.count()).then((count) => {
    idbPersistence._dbsize = count;
  });
  return updatesStore;
}

async function storeState(
  idbPersistence: IndexedDBPersistence,
  forceStore = true,
): Promise<void> {
  const updatesStore = await fetchUpdates(idbPersistence);
  if (forceStore || idbPersistence._dbsize >= PREFERRED_TRIM_SIZE) {
    await rtop(
      updatesStore.add(idbPersistence.doc.export({ mode: "snapshot" })),
    );
    await rtop(
      updatesStore.delete(IDBKeyRange.upperBound(idbPersistence._dbref, true)),
    );
    const count = await rtop(updatesStore.count());
    idbPersistence._dbsize = count;
  }
}

export class IndexedDBPersistence {
  syncedPromise: Promise<boolean>;
  name: string;
  doc: LoroDoc;
  _dbref: number;
  _dbsize: number;
  _destroyed: boolean;
  _db: IDBDatabase | null;
  _resolveSynced: (empty: boolean) => void;
  _rejectSynced: (error: unknown) => void;
  _storeTimeout: number = 1000;
  _storeTimeoutID: number | null = null;
  _lastFrontiers: Frontiers;
  _docSubscription: Subscription | null = null;

  constructor(name: string, doc: LoroDoc) {
    this.name = name;
    this.doc = doc;
    this._dbref = 0;
    this._dbsize = 0;
    this._destroyed = false;
    this._db = null;
    this._lastFrontiers = null as unknown as Frontiers;

    const {
      promise: syncedPromise,
      resolve: resolveSynced,
      reject: rejectSynced,
    } = Promise.withResolvers<boolean>();
    this.syncedPromise = syncedPromise;
    this._resolveSynced = resolveSynced;
    this._rejectSynced = rejectSynced;

    const openDBRequest = indexedDB.open(name);
    openDBRequest.onupgradeneeded = (event) => {
      const db = (event.target as unknown as { result: IDBDatabase }).result;
      db.createObjectStore(updatesStoreName, { autoIncrement: true });
      db.createObjectStore(customStoreName);
    };
    openDBRequest.onerror = (event) => {
      rejectSynced(
        new Error((event.target as unknown as { error: string }).error),
      );
    };
    openDBRequest.onsuccess = (event) => {
      const db = (event.target as unknown as { result: IDBDatabase }).result;
      db.onversionchange = () => {
        db.close();
      };
      this.initDB(db);
    };
  }

  initDB(db: IDBDatabase) {
    this._db = db;
    let vv = this.doc.oplogVersion();
    const afterApplyUpdatesCallback = (
      updatesStore: IDBObjectStore,
    ): Promise<void> | void => {
      if (this._destroyed) return;
      this._lastFrontiers = this.doc.oplogFrontiers();
      const subscription = this.doc.subscribe(() => {
        const newFrontiers = this.doc.oplogFrontiers();
        // oplog is append-only so it will never retreat
        const diff = this.doc.findIdSpansBetween(
          this._lastFrontiers,
          newFrontiers,
        ).forward;
        this._lastFrontiers = newFrontiers;
        if (diff.length === 0) return;
        const update = this.doc.export({
          mode: "updates-in-range",
          spans: diff.map((s) => ({
            id: { peer: s.peer, counter: s.counter },
            len: s.length,
          })),
        });
        rtop(updatesStore.add(update)).then(() => {
          this._dbsize++;
          if (this._dbsize >= PREFERRED_TRIM_SIZE) {
            if (this._storeTimeoutID !== null) {
              clearTimeout(this._storeTimeoutID);
            }
            this._storeTimeoutID = setTimeout(() => {
              storeState(this, false);
              this._storeTimeoutID = null;
            }, this._storeTimeout) as unknown as number;
          }
        });
      });
      this._docSubscription = subscription;
      const exported = this.doc.export({
        mode: "update",
        from: vv,
      });
      return rtop(updatesStore.add(exported)).then(() => {
        this._resolveSynced(this._dbsize === 0);
      });
    };
    fetchUpdates(this, afterApplyUpdatesCallback);
  }

  async waitForSync(): Promise<boolean> {
    return this.syncedPromise;
  }

  destroy(): void {
    if (this._storeTimeoutID !== null) clearTimeout(this._storeTimeoutID);
    this._docSubscription?.();
    this._destroyed = true;
    this._db?.close();
  }

  async clearData(): Promise<void> {
    this.destroy();
    await rtop(indexedDB.deleteDatabase(this.name));
  }

  async get(
    key: string | number | ArrayBuffer | Date,
  ): Promise<string | number | ArrayBuffer | Date> {
    const customStore = this._db
      ?.transaction([customStoreName], "readonly")
      .objectStore(customStoreName);
    if (!customStore) {
      return Promise.reject(new Error("Database is not initialized"));
    }
    return rtop(customStore.get(key));
  }

  async set(
    key: string | number | ArrayBuffer | Date,
    value: string | number | ArrayBuffer | Date,
  ): Promise<string | number | ArrayBuffer | Date> {
    const customStore = this._db
      ?.transaction([customStoreName], "readwrite")
      .objectStore(customStoreName);
    if (!customStore) {
      return Promise.reject(new Error("Database is not initialized"));
    }
    const validKey = await rtop(customStore.put(value, key));
    return validKey as string | number | ArrayBuffer | Date;
  }

  async del(key: string | number | ArrayBuffer | Date): Promise<void> {
    const customStore = this._db
      ?.transaction([customStoreName], "readwrite")
      .objectStore(customStoreName);
    if (!customStore) {
      return Promise.reject(new Error("Database is not initialized"));
    }
    await rtop(customStore.delete(key));
    return;
  }
}
