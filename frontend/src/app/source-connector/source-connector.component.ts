import { Component, OnDestroy, OnInit, ChangeDetectionStrategy } from '@angular/core';
import {
  IncrementalApi, NotificationQueue, RebuildStatus, ResetLogEntry, ResetStatus, SourceConnectorService,
} from '../services/source-connector.service';

/**
 * /source-connector (logged users only, LoggedInGuard): the management of the Source-Connector, called directly
 * (config.json "sourceConnectorBaseUrl").
 *  - Rebuild of keys, values and entries (POST /api/rebuild?mode=entries), of every connector or of one; its
 *    progress / result (GET /api/rebuild, read again every few seconds while it runs).
 *  - Reset of the APIs, incremental or not: their records deleted and polled again from the start. The APIs come from
 *    a dry run (every API, with its records and whether it is incremental); the reset needs the management password (managementSecret of the Source-Connector,
 *    typed every time, never stored) and a confirmation. Every reset stays in the log below (who, when, which APIs,
 *    records before / after, outcome), kept by the Source-Connector.
 *  - The queue of the Orion notifications (GET /api/queue): how many, the one being processed (its datasets, since
 *    when), the others; read again every few seconds while it is not empty.
 *  - The Orion entities already mapped (GET /api/entities: how many), emptied with the management password and a
 *    confirmation (DELETE /api/entities): every entity mapped again at its next notification. Not while the queue
 *    has notifications; hidden by an older Source-Connector without the endpoint (404).
 */
@Component({
  selector: 'app-source-connector',
  templateUrl: './source-connector.component.html',
  styleUrls: ['../shared/admin-page.scss', './source-connector.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class SourceConnectorComponent implements OnInit, OnDestroy {
  static readonly POLL_MS = 3000;
  readonly connectors: { value: '' | 'api' | 'orion'; label: string }[] = [
    { value: '', label: 'All connectors' },
    { value: 'api', label: 'API' },
    { value: 'orion', label: 'Orion' },
  ];

  readonly configured: boolean;

  // rebuild
  connector: '' | 'api' | 'orion' = '';
  rebuild: RebuildStatus | null = null;
  rebuildError: string | null = null;
  rebuildStarting = false;

  // incremental reset
  apis: IncrementalApi[] = [];
  apisError: string | null = null;
  readonly selected = new Set<string>();
  secret = '';
  confirming = false;
  resetStarting = false;
  resetError: string | null = null;
  reset: ResetStatus | null = null;

  // the queue of the Orion notifications
  queue: NotificationQueue | null = null;
  queueError: string | null = null;
  /** Waiting notifications listed (the others only counted). */
  static readonly WAITING_SHOWN = 10;

  // the Orion entities (undefined: an older Source-Connector without GET /api/entities)
  entities: { count: number; secretConfigured: boolean } | null | undefined = null;
  entitiesError: string | null = null; // of the emptying
  entitiesLoadError: string | null = null; // of the count
  entitiesSecret = '';
  entitiesConfirming = false;
  entitiesDeleting = false;
  entitiesDeleted: number | null = null;

  // log
  log: ResetLogEntry[] = [];
  logError: string | null = null;
  secretConfigured = true;

  private timer: any = null;

  constructor(private api: SourceConnectorService) {
    this.configured = !!api.baseUrl;
  }

  ngOnInit(): void {
    if (!this.configured) return;
    this.refresh();
    this.loadApis();
  }

  ngOnDestroy(): void {
    clearTimeout(this.timer);
  }

  /** The states of rebuild, reset and queue, and the log; again in a few seconds while something runs or waits. */
  async refresh(): Promise<void> {
    clearTimeout(this.timer);
    await Promise.all([this.loadRebuild(), this.loadReset(), this.loadLog(), this.loadQueue(), this.loadEntities()]);
    if (this.rebuild?.running || this.reset?.running || (this.queue?.queue ?? 0) > 0)
      this.timer = setTimeout(() => this.refresh(), SourceConnectorComponent.POLL_MS);
  }

  private async loadQueue(): Promise<void> {
    try {
      this.queue = await this.api.getQueue();
      this.queueError = null;
    } catch (error) {
      this.queueError = SourceConnectorComponent.messageOf(error);
    }
  }

  private async loadEntities(): Promise<void> {
    try {
      this.entities = await this.api.getEntities();
      this.entitiesLoadError = null;
    } catch (error: any) {
      if (error?.status === 404) this.entities = undefined; // an older Source-Connector: the card is not shown
      else this.entitiesLoadError = SourceConnectorComponent.messageOf(error);
    }
  }

  /** Notifications in the queue: the Source-Connector refuses to empty the entities (409). */
  get queueBusy(): boolean {
    return (this.queue?.queue ?? 0) > 0;
  }

  get canDeleteEntities(): boolean {
    return !!this.entities?.secretConfigured && this.entities.count > 0 && !!this.entitiesSecret && !this.queueBusy && !this.entitiesDeleting;
  }

  /** First click: the confirmation (how many entities, what happens next). */
  askDeleteEntities(): void {
    if (this.canDeleteEntities) {
      this.entitiesConfirming = true;
      this.entitiesDeleted = null;
      this.entitiesError = null;
    }
  }

  async confirmDeleteEntities(): Promise<void> {
    if (!this.canDeleteEntities) return;
    this.entitiesDeleting = true;
    this.entitiesError = null;
    try {
      const { deleted } = await this.api.deleteEntities(this.entitiesSecret);
      this.entitiesDeleted = deleted;
      this.entitiesSecret = '';
      this.entitiesConfirming = false;
    } catch (error) {
      this.entitiesError = SourceConnectorComponent.messageOf(error);
    } finally {
      this.entitiesDeleting = false;
    }
    await this.refresh();
  }

  cancelDeleteEntities(): void {
    this.entitiesConfirming = false;
  }

  get waitingShown() {
    return (this.queue?.waiting ?? []).slice(0, SourceConnectorComponent.WAITING_SHOWN);
  }

  /** The datasets of a notification, on one line (its ids when there is no url). */
  static datasetsOf(job: { entities?: { id?: string; url?: string }[]; moreEntities?: number } | null | undefined): string {
    const names = (job?.entities ?? []).map(e => e.url || e.id).filter(Boolean) as string[];
    return names.join(', ') + (job?.moreEntities ? ` (+${job.moreEntities})` : '') || '-';
  }

  datasetsOf(job: any): string {
    return SourceConnectorComponent.datasetsOf(job);
  }

  private async loadRebuild(): Promise<void> {
    try {
      this.rebuild = await this.api.getRebuildStatus();
    } catch (error) {
      this.rebuildError = SourceConnectorComponent.messageOf(error);
    }
  }

  private async loadReset(): Promise<void> {
    try {
      this.reset = await this.api.getResetStatus();
    } catch {
      // shown by the log / the actions
    }
  }

  private async loadLog(): Promise<void> {
    try {
      const { items, secretConfigured } = await this.api.getResetLog();
      this.log = items;
      this.secretConfigured = secretConfigured;
      this.logError = null;
    } catch (error) {
      this.logError = SourceConnectorComponent.messageOf(error);
    }
  }

  async loadApis(): Promise<void> {
    try {
      this.apis = await this.api.incrementalApis();
      this.apisError = null;
      for (const name of [...this.selected])
        if (!this.apis.some(api => api.name === name)) this.selected.delete(name);
    } catch (error) {
      this.apisError = SourceConnectorComponent.messageOf(error);
    }
  }

  async startRebuild(): Promise<void> {
    if (this.rebuildStarting || this.busy) return;
    this.rebuildStarting = true;
    this.rebuildError = null;
    try {
      await this.api.startRebuild(this.connector || undefined);
    } catch (error) {
      this.rebuildError = SourceConnectorComponent.messageOf(error);
    } finally {
      this.rebuildStarting = false;
    }
    await this.refresh();
  }

  toggleApi(name: string): void {
    if (this.selected.has(name)) this.selected.delete(name);
    else this.selected.add(name);
    this.confirming = false;
  }

  get selectedNames(): string {
    return [...this.selected].join(', ');
  }

  /** A rebuild or a reset running: the Source-Connector refuses another one (409). */
  get busy(): boolean {
    return !!(this.rebuild?.running || this.reset?.running);
  }

  get canReset(): boolean {
    return this.secretConfigured && this.selected.size > 0 && !!this.secret && !this.busy && !this.resetStarting;
  }

  /** First click: the confirmation (what will be deleted). */
  askReset(): void {
    if (this.canReset) this.confirming = true;
  }

  async confirmReset(): Promise<void> {
    if (!this.canReset) return;
    this.resetStarting = true;
    this.resetError = null;
    try {
      await this.api.startReset([...this.selected], this.secret);
      this.secret = '';
      this.selected.clear();
      this.confirming = false;
    } catch (error) {
      this.resetError = SourceConnectorComponent.messageOf(error);
    } finally {
      this.resetStarting = false;
    }
    await this.refresh();
  }

  cancelReset(): void {
    this.confirming = false;
  }

  /** The records of an API, as "MongoDB n · PostgreSQL n". */
  static counts(counts?: { mongo?: number; postgres?: number }): string {
    if (!counts) return '-';
    const parts: string[] = [];
    if (counts.mongo !== undefined) parts.push(`MongoDB ${counts.mongo}`);
    if (counts.postgres !== undefined) parts.push(`PostgreSQL ${counts.postgres}`);
    return parts.join(' · ') || '-';
  }

  counts(counts?: { mongo?: number; postgres?: number }): string {
    return SourceConnectorComponent.counts(counts);
  }

  /** The text of an HTTP error (the Source-Connector answers plain text), or its status. */
  static messageOf(error: any): string {
    if (typeof error?.error === 'string' && error.error.trim()) return error.error;
    if (error?.status === 0) return 'Source-Connector not reachable';
    return error?.message || String(error);
  }

  pretty(value: any): string {
    return JSON.stringify(value, null, 2);
  }
}
