import { ChangeDetectionStrategy, Component, EventEmitter, Input, OnChanges, Output, SimpleChanges } from '@angular/core';
import { TranslateService } from '@ngx-translate/core';
import { AiAnswer, AiInfo, AiMessage, AiOwnModel, AiQuery, BeopenAPIService } from '../../../services/be-open.service';

/** A line of the conversation: what the user wrote, or the answer (with its proposal, if it has one). */
export interface AiChatItem {
  role: 'user' | 'assistant';
  text: string;
  answer?: AiAnswer;
}

/** What the user chose to do with a proposal: put it in the form of its search, or also run it. */
export interface AiApply {
  query: AiQuery;
  run: boolean;
}

/**
 * The AI search (fifth mode of the card): a request in words, a search proposed by the LLM of the Query-Engine
 * (POST /api/ai/search). The LLM is told the names of the fields the user can see, never the data; the Query-Engine
 * checks what it proposes, and this component shows it: nothing is run until the user applies it (the form of the
 * search is filled, and with "Apply and run" the search starts as if the user had pressed Apply Query).
 *
 * The model: the one of the server, or the one of the user (provider, model and key): the key stays in the memory of
 * this page, never in the browser's storage; provider and model are remembered.
 */
@Component({
  selector: 'bx-ai-search',
  templateUrl: './ai-search.component.html',
  styleUrls: ['./ai-search.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class AiSearchComponent implements OnChanges {
  static readonly STORAGE_KEY = 'ds-ai-model';

  @Input() info: AiInfo | null = null;
  @Input() visibility = 'private';
  /** The collections of "Search in": the fields the LLM is told are those of these. */
  @Input() collections?: string[];
  /** No collection to search ("Search in" with none selected): nothing is asked. */
  @Input() blocked = false;
  /** The proposal in words, one line each (the form of the search knows how to write its filters). */
  @Input() describe: (query: AiQuery) => string[] = () => [];
  @Output() apply = new EventEmitter<AiApply>();

  items: AiChatItem[] = [];
  draft = '';
  busy = false;
  error: string | null = null;
  /** The model asked: the one of the server, or the own one */
  source: 'server' | 'own' = 'server';
  own: AiOwnModel = { provider: '', model: '', apiKey: '' };

  constructor(private api: BeopenAPIService, private translation: TranslateService) { }

  ngOnChanges(changes: SimpleChanges): void {
    if (!changes['info'] || !this.info) return;
    const saved = AiSearchComponent.readSaved();
    this.own = { provider: this.info.providers.includes(saved.provider) ? saved.provider : this.info.providers[0] ?? '', model: saved.model, apiKey: this.own.apiKey };
    // the model of the server when there is one, else the own one (the only one possible)
    if (!this.info.server) this.source = 'own';
    else if (!this.info.personalKeys) this.source = 'server';
  }

  private static readSaved(): { provider: string; model: string } {
    try {
      const value = JSON.parse(localStorage.getItem(AiSearchComponent.STORAGE_KEY) ?? 'null');
      return { provider: typeof value?.provider === 'string' ? value.provider : '', model: typeof value?.model === 'string' ? value.model : '' };
    } catch {
      return { provider: '', model: '' };
    }
  }

  /** The provider and the model are remembered in this browser; the key never. */
  rememberModel(): void {
    try {
      localStorage.setItem(AiSearchComponent.STORAGE_KEY, JSON.stringify({ provider: this.own.provider, model: this.own.model }));
    } catch {
      // not remembered - fine
    }
  }

  get canChoose(): boolean {
    return !!this.info?.server && !!this.info.personalKeys;
  }

  get ownReady(): boolean {
    return !!this.own.provider && !!this.own.model.trim() && !!this.own.apiKey.trim();
  }

  get canSend(): boolean {
    return !this.busy && !this.blocked && !!this.draft.trim() && (this.source === 'server' ? !!this.info?.server : this.ownReady);
  }

  /** The conversation as the Query-Engine takes it: the proposal of an answer is told again to the model. */
  messages(): AiMessage[] {
    return this.items.map(item => ({
      role: item.role,
      content: item.role === 'assistant' && item.answer?.query ? `${item.text}\n[proposed: ${JSON.stringify(item.answer.query)}]` : item.text,
    }));
  }

  async send(): Promise<void> {
    if (!this.canSend) return;
    this.items = [...this.items, { role: 'user', text: this.draft.trim() }];
    this.draft = '';
    this.error = null;
    this.busy = true;
    if (this.source === 'own') this.rememberModel();
    try {
      const lang = (this.translation.currentLang || this.translation.defaultLang || 'en').slice(0, 2);
      const answer = await this.api.aiSearch(this.messages(), this.visibility, {
        ...(this.collections?.length ? { collections: this.collections } : {}),
        ...(this.source === 'own' ? { llm: { provider: this.own.provider, model: this.own.model.trim(), apiKey: this.own.apiKey.trim() } } : {}),
        lang,
      });
      this.items = [...this.items, { role: 'assistant', text: answer.reply, answer }];
    } catch (error: any) {
      this.error = error?.message || String(error);
    } finally {
      this.busy = false;
    }
  }

  /** Ctrl+Enter / Cmd+Enter sends */
  onKey(event: KeyboardEvent): void {
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      void this.send();
    }
  }

  use(item: AiChatItem, run: boolean): void {
    if (item.answer?.query) this.apply.emit({ query: item.answer.query, run });
  }

  clear(): void {
    this.items = [];
    this.error = null;
  }

  lines(query: AiQuery): string[] {
    return this.describe(query);
  }

  /** The proposal as code (SQL, GraphQL), or none */
  code(query: AiQuery): string | null {
    return query.mode === 'sql' ? query.sql : query.mode === 'graphql' ? query.query : null;
  }

  /** i18n key of the name of a search */
  modeLabel(query: AiQuery): string {
    return { advanced: 'Advanced search', simple: 'Simple search', sql: 'Query SQL', graphql: 'Query GraphQL' }[query.mode];
  }

  warningField(warning: { field?: string }): string {
    return warning.field ?? '';
  }

  trackItem(index: number): number {
    return index;
  }
}
