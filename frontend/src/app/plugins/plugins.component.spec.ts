import { describe, expect, it } from 'vitest';
import { PluginsComponent } from './plugins.component';

const plugin = (id: string, extra: any = {}) =>
  ({ id, name: id.toUpperCase(), state: 'loaded', problems: [], sqlClients: [], tableClients: [], missingDrivers: [], ...extra });

const configuration: any = {
  sources: { minio: false, orion: false, api: true, sql: true, kafka: false },
  pollInterval: null, apis: [],
  sqlTables: [
    { name: 'orders', client: 'postgres' }, { name: 'shop', client: 'mysql' }, { name: 'stock', client: 'mariadb' },
    { name: 'kpi', client: 'hana' }, { name: 'sheet', client: 'googlesheets' }, { name: 'nothing' },
  ],
  kafkaTopics: [{ name: 'cdc' }, { name: 'raw' }],
  plugins: [
    plugin('googlesheets', { name: 'Google Sheets', tableClients: ['googlesheets'] }),
    plugin('hana', { name: 'SAP HANA', state: 'disabled' }),
    plugin('kafka', { name: 'Kafka', connector: { key: 'kafka', publicKey: 'kafkaTopics' } }),
    plugin('mysql', { name: 'MySQL', sqlClients: ['mysql', 'mariadb', 'singlestore'], missingDrivers: [] }),
    plugin('postgres', { name: 'PostgreSQL', sqlClients: ['postgres', 'redshift'] }),
    plugin('snowflake', { name: 'Snowflake', sqlClients: ['snowflake'], missingDrivers: ['snowflake-sdk'] }),
    plugin('future', { state: 'error', problems: ['apiVersion 2, this suite loads 1'] }),
  ],
};

describe('PluginsComponent', () => {
  it('without sourceConnectorBaseUrl: nothing asked', () => {
    const component = new PluginsComponent({ baseUrl: '', getConfiguration: async () => { throw new Error('not expected'); } } as any);
    component.ngOnInit();
    expect(component.configured).toBe(false);
    expect(component.configuration).toBeNull();
  });

  it('the plugins: state, what they give, how much they are used, problems and drivers; the counts', async () => {
    const component = new PluginsComponent({ baseUrl: 'http://sc', getConfiguration: async () => configuration } as any);
    await component.load();
    expect(component.reported).toBe(true);
    expect(component.counts).toEqual({ loaded: 5, disabled: 1, error: 1 });
    expect(component.rows.map(r => [r.id, r.state, r.kinds, r.gives, r.use])).toEqual([
      ['googlesheets', 'loaded', ['Tables not SQL'], ['googlesheets'], { key: 'One table configured', params: { count: 1 } }],
      ['hana', 'disabled', [], [], null],
      ['kafka', 'loaded', ['Connector'], ['kafka'], { key: 'Connector off with entries', params: { count: 2 } }],
      ['mysql', 'loaded', ['SQL databases'], ['mysql', 'mariadb', 'singlestore'], { key: 'Tables count', params: { count: 2 } }],
      ['postgres', 'loaded', ['SQL databases'], ['postgres', 'redshift'], { key: 'One table configured', params: { count: 1 } }],
      ['snowflake', 'loaded', ['SQL databases'], ['snowflake'], { key: 'Tables count', params: { count: 0 } }],
      ['future', 'error', [], [], null],
    ]);
    expect(component.rows.find(r => r.id === 'snowflake')!.missingDrivers).toEqual(['snowflake-sdk']);
    expect(component.rows.find(r => r.id === 'future')!.problems).toEqual(['apiVersion 2, this suite loads 1']);
    expect(component.stateLabel('loaded')).toBe('Plugin loaded');
    expect(component.stateLabel('disabled')).toBe('Plugin disabled');
    expect(component.stateLabel('error')).toBe('Plugin not loaded');
  });

  it('the tables whose database no plugin loaded gives (hana is turned off; a table without a client)', () => {
    expect(PluginsComponent.orphanTables(configuration)).toEqual([{ name: 'kpi', client: 'hana' }, { name: 'nothing', client: undefined }]);
    expect(PluginsComponent.orphanTables({ ...configuration, plugins: undefined })).toEqual([]);
  });

  it('the filter: name, folder, description, databases', async () => {
    const component = new PluginsComponent({ baseUrl: 'http://sc', getConfiguration: async () => configuration } as any);
    await component.load();
    component.filter = 'MARIADB';
    expect(component.rows.map(r => r.id)).toEqual(['mysql']);
    component.filter = 'sheets';
    expect(component.rows.map(r => r.id)).toEqual(['googlesheets']);
    component.filter = '  ';
    expect(component.rows.length).toBe(7);
  });

  it('an older Source-Connector (no plugins listed); an error shown with its text', async () => {
    const api: any = { baseUrl: 'http://sc', getConfiguration: async () => ({ sources: { minio: true, orion: false, api: true }, pollInterval: null, apis: [] }) };
    const component = new PluginsComponent(api);
    await component.load();
    expect(component.reported).toBe(false);
    expect(component.rows).toEqual([]);
    api.getConfiguration = async () => { throw { status: 0 }; };
    await component.load();
    expect(component.error).toBe('Source-Connector not reachable');
  });
});
