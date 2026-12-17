import { describe, expect, it } from 'vitest';
import { of } from 'rxjs';
import { ConfigurationComponent } from './configuration.component';
import { SourceConnectorService } from '../services/source-connector.service';

const DAY = 24 * 3600 * 1000;

describe('ConfigurationComponent', () => {
  it('without sourceConnectorBaseUrl: nothing asked', () => {
    const api: any = { baseUrl: '', getConfiguration: async () => { throw new Error('not expected'); } };
    const component = new ConfigurationComponent(api);
    component.ngOnInit();
    expect(component.configured).toBe(false);
    expect(component.configuration).toBeNull();
  });

  it('the configuration of the Source-Connector; an error shown with its text', async () => {
    const configuration = {
      sources: { minio: false, orion: true, api: true }, pollInterval: DAY,
      apis: [{ name: 'KPIs', url: 'https://kpi', method: 'GET', paginated: false, incremental: true, startDateValue: '2026-10-01', maxWindow: DAY }],
    };
    const api: any = { baseUrl: 'http://sc', getConfiguration: async () => configuration };
    const component = new ConfigurationComponent(api);
    await component.load();
    expect(component.configuration).toEqual(configuration);
    expect(component.incrementalCount).toBe(1);
    api.getConfiguration = async () => { throw { status: 0 }; };
    await component.load();
    expect(component.error).toBe('Source-Connector not reachable');
  });

  it('the connectors reported and their tables, sources, indices and topics', async () => {
    const configuration: any = {
      sources: { minio: false, orion: false, api: true, sql: true, cassandra: false, redis: true, mongodb: true, elasticsearch: true, kafka: true },
      pollInterval: null, apis: [],
      sqlTables: [{ name: 'orders', client: 'postgres', source: 'postgres://db:5432/shop/public.orders', incremental: true }],
      cassandraTables: [{ name: 'events', source: 'cassandra://c1:9042/ks.events' }],
      redisSources: [{ name: 'readings', source: 'redis://r:6379/0/readings', stream: true }],
      mongodbSources: [{ name: 'legacy', source: 'mongodb://m:27017/app/items', incremental: false }],
      elasticsearchIndices: [],
      kafkaTopics: [{ name: 'cdc', source: 'kafka://k:9092/db.orders', format: 'debezium' }],
    };
    const api: any = { baseUrl: 'http://sc', getConfiguration: async () => configuration };
    const component = new ConfigurationComponent(api);
    await component.load();
    expect(component.sources.map(s => s.key)).toEqual(['minio', 'orion', 'api', 'sql', 'cassandra', 'redis', 'mongodb', 'elasticsearch', 'kafka']);
    expect(component.showConnectors).toBe(true);
    expect(component.connectorRows.map(r => [r.connector, r.name, r.disabled, r.mode])).toEqual([
      ['sql', 'orders', false, { key: 'Read incremental' }],
      ['cassandra', 'events', true, { key: 'Read whole' }],
      ['redis', 'readings', false, { key: 'Redis stream' }],
      ['mongodb', 'legacy', false, { key: 'Read whole' }],
      ['kafka', 'cdc', false, { key: 'Kafka format', params: { format: 'debezium' } }],
    ]);
    // an older Source-Connector: only MinIO, Orion, APIs, no card of the databases
    api.getConfiguration = async () => ({ sources: { minio: true, orion: false, api: true }, pollInterval: null, apis: [] });
    await component.load();
    expect(component.sources.map(s => s.key)).toEqual(['minio', 'orion', 'api']);
    expect(component.connectorRows).toEqual([]);
    expect(component.showConnectors).toBe(false);
  });

  it('GET /api/config read by the service: unknown keys dropped, the lists of the connectors kept', async () => {
    const http: any = { get: () => of({
      sources: { minio: 1, orion: false, api: true, kafka: true, other: true }, pollInterval: 'x',
      apis: [{ name: 'a' }], kafkaTopics: [{ name: 't', source: 'kafka://k/t' }, null], sqlTables: 'no',
    }) };
    const config: any = { getSettings: () => 'http://sc' };
    const configuration = await new SourceConnectorService(http, config).getConfiguration();
    expect(configuration).toEqual({
      sources: { minio: true, orion: false, api: true, kafka: true }, pollInterval: null,
      apis: [{ name: 'a' }], kafkaTopics: [{ name: 't', source: 'kafka://k/t' }],
    });
  });

  it('a Source-Connector that lists its plugins: its connectors (a new one too) with the names of their plugins, the lists they report', async () => {
    const plugin = (id: string, name: string, connector?: { key: string; publicKey?: string }, state = 'loaded') =>
      ({ id, name, state, problems: [], sqlClients: [], tableClients: [], missingDrivers: [], ...(connector ? { connector } : {}) });
    const http: any = { get: () => of({
      sources: { minio: false, orion: false, api: false, sql: true, nats: true, kafka: false, other: true },
      pollInterval: null, apis: [],
      sqlTables: [{ name: 'orders', client: 'postgres', source: 'postgres://db/shop/orders', incremental: false }],
      natsSubjects: [{ name: 'events', source: 'nats://n:4222/events' }],
      kafkaTopics: [{ name: 'old', source: 'kafka://k/old' }],
      plugins: [plugin('kafka', 'Kafka', { key: 'kafka', publicKey: 'kafkaTopics' }, 'disabled'), plugin('nats', 'NATS', { key: 'nats', publicKey: 'natsSubjects' }), { name: 'no id' }],
    }) };
    const config: any = { getSettings: () => 'http://sc' };
    const configuration = await new SourceConnectorService(http, config).getConfiguration();
    // kafka is turned off: neither its connector nor its list; other: unknown
    expect(configuration.sources).toEqual({ minio: false, orion: false, api: false, sql: true, nats: true });
    expect((configuration as any).kafkaTopics).toBeUndefined();
    expect(configuration.plugins!.map(p => p.id)).toEqual(['kafka', 'nats']);
    const component = new ConfigurationComponent({ baseUrl: 'http://sc', getConfiguration: async () => configuration } as any);
    await component.load();
    expect(component.sources).toEqual([
      { key: 'minio', label: 'MinIO' }, { key: 'orion', label: 'Orion' }, { key: 'api', label: 'External APIs' },
      { key: 'sql', label: 'SQL databases' }, { key: 'nats', label: 'NATS' },
    ]);
    expect(component.connectorRows.map(r => [r.connector, r.label, r.name])).toEqual([['sql', 'SQL databases', 'orders'], ['nats', 'NATS', 'events']]);
  });

  it('durations and kinds', () => {
    expect([DAY, 30 * DAY, 6 * 3600 * 1000, 15 * 60 * 1000, 1500, 0, null].map(ms => ConfigurationComponent.duration(ms)))
      .toEqual([
        { key: 'One day', params: { count: 1 } }, { key: 'Days count', params: { count: 30 } }, { key: 'Hours count', params: { count: 6 } },
        { key: 'Minutes count', params: { count: 15 } }, { key: 'Milliseconds count', params: { count: 1500 } }, null, null,
      ]);
    expect(ConfigurationComponent.kind({ method: 'GET', paginated: true, incremental: false })).toBe('Paginated');
    expect(ConfigurationComponent.kind({ method: 'GET', paginated: false, batch: { from: 'x' }, incremental: false })).toBe('Batch');
    expect(ConfigurationComponent.kind({ method: 'GET', paginated: false, incremental: false })).toBe('Single request');
  });
});
