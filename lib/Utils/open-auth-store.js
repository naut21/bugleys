import defaultLogger, {} from './logger.js';
import { assertFilePath, enableWal, openSqlite } from './use-sqlite-auth-state.js';
const makeLogger = () => defaultLogger.child({ class: 'baileys' });
const openStore = async (open, logger) => {
    const [database, { makeAuthStore }] = await Promise.all([open(), import('./auth-store/store.js')]);
    try {
        return await makeAuthStore(database, logger);
    }
    catch (error) {
        await database.close();
        throw error;
    }
};
/**
 * Keeps many accounts in one SQLite file. Open the file once, and get every account from the returned store. For a file
 * with one account there is also {@link useSqliteAuthState}.
 *
 * The tables are those of whatsmeow, so you can go on with an account in whatsmeow, HyperMeow or another fork with the
 * same tables, without linking it again, and come back. Only one of them may use an account at a time: close it in one
 * before you open it in the other. A file that whatsmeow made works too. Its tables are never changed, and a version that
 * Baileys doesn't know is refused.
 *
 * @param opts - where the file is, which SQLite driver to use, and whether each save waits for the disk
 * @returns the store
 * @throws `Error` if an option can't be used, or if the file is from another store or from a version of whatsmeow that
 * this one doesn't know
 * @see https://baileys.wiki/authentication/sql-auth-store
 * @example
 * ```ts
 * const store = await openSqliteAuthStore({ dbPath: './baileys.db' })
 * const { state, saveCreds } = await store.account('alice')
 * const sock = makeWASocket({ auth: state })
 * sock.ev.on('creds.update', saveCreds)
 * ```
 */
export async function openSqliteAuthStore(opts) {
    const { dbPath, driver, synchronous = 'normal', logger = makeLogger() } = opts;
    if (dbPath !== ':memory:')
        assertFilePath(dbPath);
    if (synchronous !== 'normal' && synchronous !== 'full') {
        throw new Error("`synchronous` must be 'normal' or 'full'");
    }
    return openStore(async () => {
        // loaded here, so that those who use another store don't pay for this one
        const { openSqliteDatabase } = await import('./auth-store/database.js');
        const db = await openSqlite(dbPath, driver);
        try {
            // whatsmeow relies on it when it deletes a device, and so does this store
            db.exec('PRAGMA foreign_keys = ON');
            const { count } = db.prepare('SELECT count(*) AS count FROM sqlite_master').get();
            // how an existing file is written is the choice of whoever made it
            if (count === 0)
                await enableWal(db);
            const { journal_mode: mode } = db.prepare('PRAGMA journal_mode').get();
            if (synchronous === 'full') {
                db.exec('PRAGMA synchronous = FULL');
                // without it, macOS leaves the data in the cache of the disk, where a power cut loses it
                db.exec('PRAGMA fullfsync = ON');
            }
            else if (mode === 'wal') {
                // in other modes it could damage the file
                db.exec('PRAGMA synchronous = NORMAL');
            }
            if (mode === 'wal' && dbPath !== ':memory:') {
                // Apple's SQLite, which Bun uses on macOS, cuts the write-ahead log to 32 KB after each checkpoint. The next
                // commits then wait while it grows again. Let it keep the size it reaches between two checkpoints.
                const pragma = (name) => Number(db.prepare(`PRAGMA ${name}`).get()?.[name]);
                const limit = pragma('journal_size_limit');
                // The log starts with a header of 32 bytes, and each page in it has one of 24 bytes
                const size = 32 + pragma('wal_autocheckpoint') * (24 + pragma('page_size'));
                if (limit > 0 && limit < size)
                    db.exec(`PRAGMA journal_size_limit = ${size}`);
            }
            return openSqliteDatabase(db);
        }
        catch (error) {
            db.close();
            throw error;
        }
    }, logger);
}
/**
 * Keeps many accounts in a Postgres database, also for several processes. It works like {@link openSqliteAuthStore}, with
 * the same tables.
 *
 * @param opts - the connections to the database
 * @returns the store
 * @throws `Error` if the database has tables of a version of whatsmeow that this one doesn't know
 * @see https://baileys.wiki/authentication/sql-auth-store
 * @example
 * ```ts
 * const pool = new Pool({
 *   connectionString: process.env.DATABASE_URL,
 *   keepAlive: true,
 *   connectionTimeoutMillis: 60_000,
 *   query_timeout: 60_000,
 *   idle_in_transaction_session_timeout: 60_000
 * })
 * const store = await openPostgresAuthStore({ pool })
 * const { state, saveCreds } = await store.account('alice')
 * ```
 */
export async function openPostgresAuthStore(opts) {
    const { pool, logger = makeLogger() } = opts;
    return openStore(async () => (await import('./auth-store/database.js')).openPostgresDatabase(pool, logger), logger);
}
