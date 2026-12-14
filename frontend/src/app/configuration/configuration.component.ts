import { Component, OnInit, ChangeDetectionStrategy } from '@angular/core';
import { CONNECTOR_KEYS, CONNECTOR_LISTS, ConnectorKey, ConnectorSource, PolledApi, PublicConfiguration, SourceConnectorService } from '../services/source-connector.service';
import { SourceConnectorComponent } from '../source-connector/source-connector.component';

const MINUTE = 60 * 1000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;

const CONNECTOR_LABELS: Record<ConnectorKey, string> = {
  minio: 'MinIO', orion: 'Orion', api: 'External APIs', sql: 'SQL databases', cassandra: 'Cassandra', redis: 'Redis',
  mongodb: 'MongoDB', elasticsearch: 'Elasticsearch', kafka: 'Kafka',
};

/** A row of the table of the databases and streams read by the connectors. */
export interface ConnectorRow {
  connector: ConnectorKey;
  label: string;
  /** the connector is turned off: the source is configured but not read */
  disabled: boolean;
  name?: string;
  source?: string;
  /** how it is read, an i18n key and its params */
  mode: { key: string; params?: Record<string, string> } | null;
}

/**
 * /configuration (everyone, no guard): what can be seen of the configuration of the Source-Connector, read only
 * (GET /api/config, which shows nothing secret): the sources enabled (MinIO, Orion, APIs), how often the APIs are
 * polled, and every API polled - its url, whether it is paginated / batch, incremental or not and, if it is, its
 * start date and the longest window of one request (maxWindow); then the tables, sources, indices and topics of the
 * other connectors (SQL, Cassandra, Redis, MongoDB, Elasticsearch, Kafka) - never connections, credentials or queries.
 */
@Component({
  selector: 'app-configuration',
  templateUrl: './configuration.component.html',
  styleUrls: ['../shared/admin-page.scss', './configuration.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class ConfigurationComponent implements OnInit {
  readonly configured: boolean;
  configuration: PublicConfiguration | null = null;
  error: string | null = null;
  loading = false;

  /** The connectors the Source-Connector reports (an older one: MinIO, Orion, APIs). */
  get sources(): { key: ConnectorKey; label: string }[] {
    const sources = this.configuration?.sources;
    return CONNECTOR_KEYS.filter(key => sources?.[key] !== undefined).map(key => ({ key, label: CONNECTOR_LABELS[key] }));
  }

  /** The tables / sources / indices / topics of the connectors after the APIs, one row each. */
  static connectorRows(configuration: PublicConfiguration | null): ConnectorRow[] {
    if (!configuration) return [];
    const rows: ConnectorRow[] = [];
    for (const [connector, list] of Object.entries(CONNECTOR_LISTS) as [keyof typeof CONNECTOR_LISTS, string][])
      for (const entry of (configuration as any)[list] as ConnectorSource[] || [])
        rows.push({
          connector, label: CONNECTOR_LABELS[connector], disabled: configuration.sources[connector] === false,
          name: entry.name, source: entry.source, mode: ConfigurationComponent.mode(connector, entry),
        });
    return rows;
  }

  /** How a source is read: incremental or whole, stream or keys, the format of a topic. */
  static mode(connector: ConnectorKey, entry: ConnectorSource): ConnectorRow['mode'] {
    if (connector === 'redis') return { key: entry.stream ? 'Redis stream' : 'Redis keys' };
    if (connector === 'kafka') return { key: 'Kafka format', params: { format: entry.format || 'json' } };
    if (connector === 'cassandra') return { key: 'Read whole' };
    if (typeof entry.incremental === 'boolean') return { key: entry.incremental ? 'Read incremental' : 'Read whole' };
    return null;
  }

  get connectorRows(): ConnectorRow[] {
    return ConfigurationComponent.connectorRows(this.configuration);
  }

  /** The card of the databases and streams: some configured, or one of those connectors enabled. */
  get showConnectors(): boolean {
    const sources = this.configuration?.sources;
    return this.connectorRows.length > 0 || Object.keys(CONNECTOR_LISTS).some(key => sources?.[key as ConnectorKey]);
  }

  constructor(private api: SourceConnectorService) {
    this.configured = !!api.baseUrl;
  }

  ngOnInit(): void {
    if (this.configured)
      void this.load();
  }

  async load(): Promise<void> {
    this.loading = true;
    try {
      this.configuration = await this.api.getConfiguration();
      this.error = null;
    } catch (error) {
      this.error = SourceConnectorComponent.messageOf(error);
    } finally {
      this.loading = false;
    }
  }

  /** A duration as an i18n key and its count: days, hours, minutes when exact, else ms; null when not set. */
  static duration(ms: number | null | undefined): { key: string; params: { count: number } } | null {
    if (typeof ms !== 'number' || !Number.isFinite(ms) || ms <= 0) return null;
    if (ms % DAY === 0) return { key: ms === DAY ? 'One day' : 'Days count', params: { count: ms / DAY } };
    if (ms % HOUR === 0) return { key: 'Hours count', params: { count: ms / HOUR } };
    if (ms % MINUTE === 0) return { key: 'Minutes count', params: { count: ms / MINUTE } };
    return { key: 'Milliseconds count', params: { count: ms } };
  }

  duration(ms: number | null | undefined): { key: string; params: { count: number } } | null {
    return ConfigurationComponent.duration(ms);
  }

  /** How the API is read: batch, paginated, or a single request. */
  static kind(api: PolledApi): string {
    if (api.batch) return 'Batch';
    if (api.paginated) return 'Paginated';
    return 'Single request';
  }

  kind(api: PolledApi): string {
    return ConfigurationComponent.kind(api);
  }

  get incrementalCount(): number {
    return (this.configuration?.apis || []).filter(api => api.incremental).length;
  }
}
