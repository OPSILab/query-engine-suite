import { HttpClient } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { firstValueFrom } from 'rxjs';
import { ConfigService } from './config.service';

/** Records of an API: in MongoDB and PostgreSQL (each one only if the Source-Connector writes there). */
export interface RecordCounts { mongo?: number; postgres?: number; }

/** GET /api/rebuild: the last (or running) rebuild. */
export interface RebuildStatus {
  running: boolean;
  mode?: string;
  connector?: string | null;
  startedAt?: string;
  finishedAt?: string;
  result?: any;
  error?: string;
}

/** GET /api/incremental/reset: the last (or running) reset. */
export interface ResetStatus {
  running: boolean;
  phase?: 'deleting' | 'polling' | 'done';
  apis?: string[];
  startedAt?: string;
  finishedAt?: string;
  result?: { name: string; url: string; before?: RecordCounts; after?: RecordCounts }[];
  error?: string;
}

/** An incremental API with its records (dry run of the reset). */
/** An API of the Source-Connector (dry run of POST /api/incremental/reset: every API, incremental or not). */
export interface IncrementalApi { name: string; url: string; incremental?: boolean; records: RecordCounts; }

/** A backup of the apiConnector data (GET /api/backups). */
export interface ApiBackup {
  id: string;
  createdAt: string;
  by: string;
  kind: 'manual' | 'before-restore' | string;
  label?: string;
  counts: { records?: number; postgres?: number; incrementalstate?: number };
  restoredAt?: string;
  restoredBy?: string;
}

/** The backup action running, or the last one. */
export interface BackupStatus {
  running: boolean;
  action?: 'backup' | 'restore' | 'delete';
  id?: string;
  label?: string;
  by?: string;
  phase?: string;
  before?: string;
  startedAt?: string;
  finishedAt?: string;
  error?: string;
  result?: any;
}

/** A backup, restore or delete done (GET /api/backups/log). */
export interface BackupLogEntry {
  logId: string;
  at: string;
  action: 'backup' | 'restore' | 'delete';
  by: string;
  id?: string;
  label?: string;
  outcome: 'done' | 'error';
  error?: string;
  result?: any;
}

/** A reset done (GET /api/incremental/reset/log), kept by the Source-Connector. */
export interface ResetLogEntry {
  id: string;
  startedAt: string;
  finishedAt?: string;
  by: string;
  apis: string[];
  result?: { name: string; url: string; before?: RecordCounts; after?: RecordCounts }[];
  outcome: 'running' | 'done' | 'error' | 'interrupted';
  error?: string;
}

/** An Orion notification waiting or being processed (GET /api/queue). */
export interface QueuedNotification {
  receivedAt: string;
  /** Only the one being processed. */
  startedAt?: string;
  entities?: { id?: string; url?: string }[];
  /** Entities beyond the first 20, not listed. */
  moreEntities?: number;
}

/** GET /api/queue: the Orion notifications waiting or being processed, one at a time in arrival order. */
export interface NotificationQueue {
  queue: number;
  processing: QueuedNotification | null;
  waiting: QueuedNotification[];
}

/** An API polled by the Source-Connector, as GET /api/config shows it (nothing secret). */
export interface PolledApi {
  name?: string;
  /** Credentials in the url hidden by the Source-Connector. */
  url?: string;
  method: string;
  paginated: boolean;
  batch?: { from?: string };
  incremental: boolean;
  startDateValue?: string | number | null;
  /** ms */
  maxWindow?: number | null;
  /** Configured without an end date param: not applied. */
  maxWindowIgnored?: boolean;
}

/**
 * The connectors of a Source-Connector that does not list its plugins (an older one: only minio, orion, api); a newer
 * one reports its own: those of the core and those of its plugins (PublicConfiguration.plugins).
 */
export const CONNECTOR_KEYS = ['minio', 'orion', 'api', 'sql', 'cassandra', 'redis', 'mongodb', 'elasticsearch', 'kafka'] as const;
/** minio, orion, api, sql (the core) or the key of the connector of a plugin */
export type ConnectorKey = string;

/** A table / source / index / topic read by a connector, as GET /api/config shows it (never credentials or queries). */
export interface ConnectorSource {
  name?: string;
  /** host, port, database, table... as stored in the documents */
  source?: string;
  /** sqlTables: the kind of database */
  client?: string;
  /** sqlTables, mongodbSources, elasticsearchIndices */
  incremental?: boolean;
  /** redisSources: a stream (else keys) */
  stream?: boolean;
  /** kafkaTopics: json, text, debezium */
  format?: string;
}

/** The lists of GET /api/config, one per connector after the APIs, of a Source-Connector that does not list its plugins. */
export const CONNECTOR_LISTS = {
  sql: 'sqlTables', cassandra: 'cassandraTables', redis: 'redisSources', mongodb: 'mongodbSources',
  elasticsearch: 'elasticsearchIndices', kafka: 'kafkaTopics',
} as const;
type ConnectorListKey = typeof CONNECTOR_LISTS[keyof typeof CONNECTOR_LISTS];

/** A plugin of the Source-Connector (plugins/<id>), as GET /api/config shows it: no code, no configuration. */
export interface PluginInfo {
  /** the name of its folder */
  id: string;
  /** loaded; disabled: in config.plugins.disabled; error: not loaded (problems says why) */
  state: 'loaded' | 'disabled' | 'error';
  problems: string[];
  name?: string;
  description?: string;
  apiVersion?: unknown;
  /** the kinds of database of the SQL connector it gives */
  sqlClients: string[];
  /** the tables that are not SQL it gives (Google Sheets, Delta Lake, Prometheus...) */
  tableClients: string[];
  /** the connector it gives, and the list of GET /api/config with its entries */
  connector?: { key: string; publicKey?: string };
  /** optional drivers its databases need, not installed */
  missingDrivers: string[];
}

/** GET /api/config: what anyone may see of the configuration of the Source-Connector. */
export interface PublicConfiguration extends Partial<Record<ConnectorListKey, ConnectorSource[]>> {
  /** only the connectors the Source-Connector knows (an older one: minio, orion, api) */
  sources: Record<ConnectorKey, boolean> & { minio: boolean; orion: boolean; api: boolean };
  /** ms */
  pollInterval: number | null;
  apis: PolledApi[];
  /** its plugins; undefined: an older Source-Connector, which does not list them */
  plugins?: PluginInfo[];
}

/** A connector that has entries after the APIs (sql and those of the plugins) and the list of GET /api/config with them. */
export interface ConnectorList {
  key: ConnectorKey;
  list: string;
  /** the name of its plugin */
  label?: string;
}

/** The connectors with a list of entries: sql and the connectors of the plugins loaded (an older Source-Connector: CONNECTOR_LISTS). */
export function connectorLists(configuration: Pick<PublicConfiguration, 'plugins'> | null | undefined): ConnectorList[] {
  if (!configuration?.plugins)
    return Object.entries(CONNECTOR_LISTS).map(([key, list]) => ({ key, list }));
  return [
    { key: 'sql', list: 'sqlTables' },
    ...configuration.plugins
      .filter(plugin => plugin.state === 'loaded' && plugin.connector?.key && plugin.connector.publicKey)
      .map(plugin => ({ key: plugin.connector!.key, list: plugin.connector!.publicKey!, label: plugin.name || plugin.id })),
  ];
}

const strings = (value: unknown): string[] => Array.isArray(value) ? value.filter(item => typeof item === 'string') : [];

/** A plugin of the answer, checked (an entry without an id: dropped). */
function pluginOf(value: any): PluginInfo | null {
  if (!value || typeof value !== 'object' || typeof value.id !== 'string') return null;
  const connector = value.connector && typeof value.connector.key === 'string'
    ? { key: value.connector.key, ...(typeof value.connector.publicKey === 'string' ? { publicKey: value.connector.publicKey } : {}) }
    : undefined;
  return {
    id: value.id,
    state: ['loaded', 'disabled', 'error'].includes(value.state) ? value.state : 'error',
    problems: strings(value.problems),
    ...(typeof value.name === 'string' ? { name: value.name } : {}),
    ...(typeof value.description === 'string' ? { description: value.description } : {}),
    ...(value.apiVersion !== undefined ? { apiVersion: value.apiVersion } : {}),
    sqlClients: strings(value.sqlClients),
    tableClients: strings(value.tableClients),
    ...(connector ? { connector } : {}),
    missingDrivers: strings(value.missingDrivers),
  };
}

/**
 * The management API of the Source-Connector, called directly (config.json "sourceConnectorBaseUrl", e.g.
 * http://localhost:3000; the requests get the user's token from TokenInterceptor): rebuild of keys / values /
 * entries, reset of the incremental APIs (with the management password) and its log, the queue of the Orion
 * notifications.
 */
@Injectable({ providedIn: 'root' })
export class SourceConnectorService {
  constructor(private http: HttpClient, private config: ConfigService) { }

  /** The base url of the Source-Connector; '' when not configured (the page says so). */
  get baseUrl(): string {
    const url = this.config.getSettings('sourceConnectorBaseUrl', '');
    return typeof url === 'string' ? url.replace(/\/+$/, '') : '';
  }

  private url(path: string): string {
    return `${this.baseUrl}/api${path}`;
  }

  /** What anyone may see of the configuration (no authentication needed). */
  getConfiguration(): Promise<PublicConfiguration> {
    return firstValueFrom(this.http.get<Partial<PublicConfiguration>>(this.url('/config'))).then(res => {
      const plugins = Array.isArray(res?.plugins) ? res!.plugins!.map(pluginOf).filter((plugin): plugin is PluginInfo => !!plugin) : undefined;
      // the connectors it knows: those of the core and of its plugins loaded (an older one: CONNECTOR_KEYS), in its order
      const known: string[] = plugins
        ? ['minio', 'orion', 'api', 'sql', ...plugins.filter(plugin => plugin.state === 'loaded' && plugin.connector).map(plugin => plugin.connector!.key)]
        : [...CONNECTOR_KEYS];
      const sources: PublicConfiguration['sources'] = { minio: !!res?.sources?.minio, orion: !!res?.sources?.orion, api: !!res?.sources?.api };
      for (const key of Object.keys(res?.sources && typeof res.sources === 'object' ? res.sources : {}))
        if (known.includes(key))
          sources[key] = !!res!.sources![key];
      const configuration: PublicConfiguration = {
        sources,
        pollInterval: typeof res?.pollInterval === 'number' ? res.pollInterval : null,
        apis: Array.isArray(res?.apis) ? res!.apis! : [],
        ...(plugins ? { plugins } : {}),
      };
      for (const { list } of connectorLists(configuration)) {
        const entries = (res as any)?.[list];
        if (Array.isArray(entries))
          (configuration as any)[list] = entries.filter((entry: unknown) => entry && typeof entry === 'object');
      }
      return configuration;
    });
  }

  /** The queue of the Orion notifications (an older Source-Connector answers only { queue }). */
  getQueue(): Promise<NotificationQueue> {
    return firstValueFrom(this.http.get<Partial<NotificationQueue>>(this.url('/queue'))).then(res => ({
      queue: Number.isInteger(res?.queue) ? res!.queue! : 0,
      processing: res?.processing ?? null,
      waiting: Array.isArray(res?.waiting) ? res!.waiting! : [],
    }));
  }

  getRebuildStatus(): Promise<RebuildStatus> {
    return firstValueFrom(this.http.get<RebuildStatus>(this.url('/rebuild')));
  }

  /** Rebuilds keys, values and entries (mode=entries) of one connector, or of api and orion. */
  startRebuild(connector?: 'api' | 'orion'): Promise<any> {
    const params: Record<string, string> = { mode: 'entries', ...(connector ? { connector } : {}) };
    return firstValueFrom(this.http.post(this.url('/rebuild'), {}, { params }));
  }

  /** The incremental APIs with their records (dry run: nothing changed, no password needed). */
  incrementalApis(): Promise<IncrementalApi[]> {
    return firstValueFrom(this.http.post<{ apis: IncrementalApi[] }>(this.url('/incremental/reset'), {}, { params: { dryRun: 'true' } }))
      .then(res => (Array.isArray(res?.apis) ? res.apis : []));
  }

  getResetStatus(): Promise<ResetStatus> {
    return firstValueFrom(this.http.get<ResetStatus>(this.url('/incremental/reset')));
  }

  /** Deletes the records of the APIs named and polls them again from the start; the management password needed. */
  startReset(names: string[], secret: string): Promise<{ started: boolean; apis: string[] }> {
    return firstValueFrom(this.http.post<{ started: boolean; apis: string[] }>(this.url('/incremental/reset'), { names },
      { headers: { 'X-Management-Secret': secret } }));
  }

  /** The backups of the API data (newest first), the action running or the last one, the limit kept. */
  getBackups(): Promise<{ items: ApiBackup[]; status: BackupStatus; maxBackups: number; secretConfigured: boolean }> {
    return firstValueFrom(this.http.get<any>(this.url('/backups'))).then(res => ({
      items: Array.isArray(res?.items) ? res.items : [],
      status: res?.status && typeof res.status === 'object' ? res.status : { running: false },
      maxBackups: Number.isInteger(res?.maxBackups) ? res.maxBackups : 0,
      secretConfigured: res?.secretConfigured === true,
    }));
  }

  getBackupLog(): Promise<BackupLogEntry[]> {
    return firstValueFrom(this.http.get<{ items: BackupLogEntry[] }>(this.url('/backups/log'), { params: { limit: '50' } }))
      .then(res => (Array.isArray(res?.items) ? res.items : []));
  }

  /** A backup of the API data as they are now (in background); the management password needed. */
  createBackup(label: string, secret: string): Promise<{ started: boolean }> {
    return firstValueFrom(this.http.post<{ started: boolean }>(this.url('/backups'), label ? { label } : {},
      { headers: { 'X-Management-Secret': secret } }));
  }

  /** The API data replaced by a backup, after a backup of them (in background); the management password needed. */
  restoreBackup(id: string, secret: string): Promise<{ started: boolean; id: string }> {
    return firstValueFrom(this.http.post<{ started: boolean; id: string }>(this.url(`/backups/${encodeURIComponent(id)}/restore`), {},
      { headers: { 'X-Management-Secret': secret } }));
  }

  deleteBackup(id: string, secret: string): Promise<{ id: string }> {
    return firstValueFrom(this.http.delete<{ id: string }>(this.url(`/backups/${encodeURIComponent(id)}`),
      { headers: { 'X-Management-Secret': secret } }));
  }

  /** How many Orion entities are stored (GET /api/entities; an older Source-Connector: 404). */
  getEntities(): Promise<{ count: number; secretConfigured: boolean }> {
    return firstValueFrom(this.http.get<any>(this.url('/entities'))).then(res => ({
      count: Number.isInteger(res?.count) ? res.count : 0,
      secretConfigured: res?.secretConfigured === true,
    }));
  }

  /** Empties the Orion entities (every one mapped again at its next notification); the management password needed. */
  deleteEntities(secret: string): Promise<{ deleted: number }> {
    return firstValueFrom(this.http.delete<{ deleted: number }>(this.url('/entities'), { headers: { 'X-Management-Secret': secret } }));
  }

  getResetLog(): Promise<{ items: ResetLogEntry[]; secretConfigured: boolean }> {
    return firstValueFrom(this.http.get<{ items: ResetLogEntry[]; secretConfigured: boolean }>(this.url('/incremental/reset/log')))
      .then(res => ({ items: Array.isArray(res?.items) ? res.items : [], secretConfigured: res?.secretConfigured === true }));
  }
}
