import { Component, OnInit, ChangeDetectionStrategy } from '@angular/core';
import { ConnectorSource, PluginInfo, PublicConfiguration, SourceConnectorService } from '../services/source-connector.service';
import { SourceConnectorComponent } from '../source-connector/source-connector.component';

/** A row of the table of the plugins. */
export interface PluginRow {
  id: string;
  name: string;
  description?: string;
  state: PluginInfo['state'];
  problems: string[];
  /** what it gives, i18n keys: SQL databases, Tables not SQL, Connector */
  kinds: string[];
  /** its databases / tables of the SQL connector, or the key of its connector */
  gives: string[];
  /** how much it is used, an i18n key and its params; null: turned off or not loaded */
  use: { key: string; params?: Record<string, string | number> } | null;
  missingDrivers: string[];
}

/** A table of the SQL connector whose kind of database no plugin loaded gives (it is not read). */
export interface OrphanTable {
  name?: string;
  client?: string;
}

/**
 * /plugins (everyone, no guard, like the configuration): the plugins of the Source-Connector (GET /api/config, no code,
 * nothing secret) - one per folder of plugins/: loaded, turned off (config.plugins.disabled) or not loaded and why,
 * what it gives (databases and tables of the SQL connector, a connector), how much it is used (the tables of the
 * configuration, its connector on or off), the optional drivers it misses; the tables whose database has no plugin.
 * Read only: a plugin is turned off in the configuration (or with the guided setup) and removed by deleting its
 * folder, then the services are restarted.
 */
@Component({
  selector: 'app-plugins',
  templateUrl: './plugins.component.html',
  styleUrls: ['../shared/admin-page.scss', './plugins.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class PluginsComponent implements OnInit {
  readonly configured: boolean;
  configuration: PublicConfiguration | null = null;
  error: string | null = null;
  loading = false;
  /** part of a name, an id or a database */
  filter = '';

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

  /** The Source-Connector lists its plugins (an older one does not). */
  get reported(): boolean {
    return Array.isArray(this.configuration?.plugins);
  }

  /** One row per plugin, in the order of the Source-Connector (by id). */
  static rows(configuration: PublicConfiguration | null): PluginRow[] {
    const tables: ConnectorSource[] = configuration?.sqlTables || [];
    return (configuration?.plugins || []).map(plugin => {
      const clients = [...plugin.sqlClients, ...plugin.tableClients];
      const kinds = [
        ...(plugin.sqlClients.length ? ['SQL databases'] : []),
        ...(plugin.tableClients.length ? ['Tables not SQL'] : []),
        ...(plugin.connector ? ['Connector'] : []),
      ];
      let use: PluginRow['use'] = null;
      if (plugin.state === 'loaded') {
        if (plugin.connector) {
          const key = plugin.connector.key;
          const entries = plugin.connector.publicKey ? ((configuration as any)[plugin.connector.publicKey] || []).length : 0;
          use = { key: (configuration?.sources[key] ? 'Connector on' : 'Connector off') + (entries === 1 ? ' with one entry' : ' with entries'), params: { count: entries } };
        } else if (clients.length) {
          const count = tables.filter(table => table.client && clients.includes(table.client)).length;
          use = { key: count === 1 ? 'One table configured' : 'Tables count', params: { count } };
        }
      }
      return {
        id: plugin.id, name: plugin.name || plugin.id, description: plugin.description, state: plugin.state, problems: plugin.problems,
        kinds, gives: plugin.connector ? [...clients, plugin.connector.key] : clients, use, missingDrivers: plugin.missingDrivers,
      };
    });
  }

  /** The tables of the SQL connector whose database no plugin loaded gives (only when the plugins are listed). */
  static orphanTables(configuration: PublicConfiguration | null): OrphanTable[] {
    if (!configuration?.plugins) return [];
    const given = new Set(configuration.plugins.filter(plugin => plugin.state === 'loaded').flatMap(plugin => [...plugin.sqlClients, ...plugin.tableClients]));
    return (configuration.sqlTables || []).filter(table => !table.client || !given.has(table.client)).map(table => ({ name: table.name, client: table.client }));
  }

  /** The rows that match the filter (name, id, description, databases, connector). */
  static filtered(rows: PluginRow[], filter: string): PluginRow[] {
    const text = filter.trim().toLowerCase();
    if (!text) return rows;
    return rows.filter(row => [row.id, row.name, row.description || '', ...row.gives].some(value => value.toLowerCase().includes(text)));
  }

  get rows(): PluginRow[] {
    return PluginsComponent.filtered(PluginsComponent.rows(this.configuration), this.filter);
  }

  get orphanTables(): OrphanTable[] {
    return PluginsComponent.orphanTables(this.configuration);
  }

  /** How many plugins are in each state. */
  get counts(): Record<PluginInfo['state'], number> {
    const counts = { loaded: 0, disabled: 0, error: 0 };
    for (const plugin of this.configuration?.plugins || []) counts[plugin.state]++;
    return counts;
  }

  /** The i18n key of a state. */
  stateLabel(state: PluginInfo['state']): string {
    return state === 'loaded' ? 'Plugin loaded' : state === 'disabled' ? 'Plugin disabled' : 'Plugin not loaded';
  }
}
