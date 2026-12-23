import { AfterViewInit, Component, ElementRef, EventEmitter, HostListener, Input, NgZone, OnChanges, OnDestroy, OnInit, Output, SimpleChanges, ViewChild, ChangeDetectionStrategy } from '@angular/core';
import { Observable, Subscription, defer, finalize, firstValueFrom, take } from 'rxjs';
import { ToastService, ToastStatus } from '../../services/toast.service';

import { MODE_NOTICES, NoticesService, SiteNotice } from '../../services/notices.service';
import { BeopenAPIService, AiInfo, AiQuery, UnwrapOptions, ResultFields, ResultFieldsMode, CollectionInfo, QueryWarning, ResultsPage, SuggestionsPage, AdvancedOptions, AggregateType, AggregateOp, SortField } from '../../services/be-open.service';
import { BucketObject } from '../../model/BucketObject';
import { TranslateService } from '@ngx-translate/core';
import { UntypedFormGroup, UntypedFormControl } from '@angular/forms';
import { BeopenUser } from '../../model/beopen-user';
import { ActivatedRoute, Router } from '@angular/router';
import { SharedService } from '../../services/shared.service';
import { DataSpaceService } from '../data-space.service';
import { AuthService } from '../../auth/services/auth.service';
import { ConfigService } from '../../services/config.service';
import { QueryRequest, SNIPPET_LANGS, SnippetLang, toSnippet } from './request-snippets';
import { FALLBACK_GQL_EXAMPLES, GqlExample, SOURCES_DISCOVERY_QUERY, SURVEYS_DISCOVERY_QUERY, buildGqlExamples } from './graphql-editor/graphql-examples';
import { DEFAULT_SQL_EXAMPLES, SqlExample } from './sql-editor/sql-editor.component';
import { AiApply } from './ai-search/ai-search.component';

/**
 * A filter of a ready search, of the kind of an Advanced search line (its value type):
 * String a value ({ key, value }), Date a range ({ key, from, to, utc }), Exists the field is there ({ key, exists: true }),
 * Missing it is not ({ key, exists: false }), Number a range of numbers ({ key, min, max }), One of a list ({ key, in }:
 * the values comma-separated in value), Not equal ({ key, not }), Contains ({ key, contains }), Starts with
 * ({ key, startsWith }): the text in value.
 */
export type FilterType = 'String' | 'Number' | 'One of' | 'Not equal' | 'Contains' | 'Starts with' | 'Date' | 'Exists' | 'Missing';
export interface PresetFilter {
  key: string;
  type: FilterType;
  value?: string;
  from?: string;
  to?: string;
  utc?: boolean;
  min?: string;
  max?: string;
}

/**
 * What a ready search sets besides the filters (config.json "result", "match", "sameElement"): the output and its
 * options, as the form holds them (see QueryEngineComponent.resultState). Without them: the documents, no sort, every
 * filter, no same element.
 */
export interface ResultState {
  output: 'documents' | AggregateType;
  sortText: string;
  distinctField: string;
  distinctSort: 'count' | 'value';
  aggregateLimit: number | null;
  statsBy: string;
  statsMeasures: string;
  statsSortBy: string;
  statsOrder: 'asc' | 'desc';
  pipelineText: string;
  fieldsDocuments: number | null;
  sampleSize: number | null;
  matchAny: boolean;
  sameElement: string;
}

/**
 * A ready Advanced search of config.json ("presetSearches"): a button that fills the filters, and the fields of the
 * results (select / extract / narrow and their paths) when it has them.
 */
export interface PresetSearch {
  label: string;
  filters: PresetFilter[];
  fields?: ResultFields;
  /** The group of the button (the layouts cards / groups / expand); none: the "Other searches" group. */
  group?: string;
  /** The output and the filter options it sets (config.json "result", "match", "sameElement"); none: the defaults. */
  result?: ResultState;
  /** The collections it searches (config.json "collections", ids such as "orion"); none: the ones selected. */
  collections?: string[];
}

/**
 * How the ready searches are shown (config.json "presetSearchesLayout"):
 *  - buttons: one row of buttons, each as wide as its label (the default)
 *  - cards: a card per group, all of the same size, its buttons one under the other (scrolling past five)
 *  - groups: a row of group buttons; the buttons of the group clicked appear below them, in a grid
 *  - expand: a row of group buttons; the group clicked opens in place, with its buttons inside it
 */
export type PresetLayout = 'buttons' | 'cards' | 'groups' | 'expand';
export const PRESET_LAYOUTS: PresetLayout[] = ['buttons', 'cards', 'groups', 'expand'];

/** A group of ready searches: its name (other: the searches without a group, named "Other searches"). */
export interface PresetGroup {
  name: string;
  other: boolean;
  presets: PresetSearch[];
}

/**
 * Ported from the main dashboard's QueryEngineComponent
 * (src/app/pages/data-space/query-engine/query-engine.component.ts).
 *
 * Changes made while porting:
 * - The "Query SQL" tab no longer loads an <iframe src="assets/autocomplete/index.html">
 *   talking back to this component through window.postMessage. It now embeds
 *   <bx-sql-editor> directly and binds its value with [(value)]="sqlQuery" -
 *   a real Angular component instead of a vanilla HTML/JS/CSS page copied into
 *   assets/ at build time (see angular.json in the main dashboard).
 * - sqlQuery is a plain instance field now. In the original file it was
 *   actually a module-level `export let sqlQuery` variable shadowing an
 *   unused `this.sqlQuery` class field of the same name (the postMessage
 *   handler wrote to the module-level one, minioQuery() read the same
 *   module-level one) - that indirection is gone along with the iframe.
 * - Fields that were declared but never read anywhere in this component
 *   (pdfSrc, isImage/isText/isPdf/isGeoJson, dialogData, map, ...) were
 *   dropped; they look like leftovers copy-pasted from DataSpaceComponent.
 * - configService is no longer injected: it was only used to build the old
 *   sqlEditorUrl.
 * - On a getUser() failure the original redirects to "/register-user" (a
 *   dashboard-only route). This standalone project has no such route, so it
 *   just surfaces a toast instead - adjust this if you wire the same auth
 *   flow back in.
 */
@Component({
  selector: 'ngx-query-engine',
  templateUrl: './query-engine.component.html',
  styleUrls: ['./query-engine.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class QueryEngineComponent implements OnInit, OnChanges, AfterViewInit, OnDestroy {

  form: UntypedFormGroup;
  modes: string[] = ["Simple search", "Advanced search", "Query SQL", "Query GraphQL"];
  /** The fifth mode, when the Query-Engine has the AI search on (see refreshModes). */
  static readonly AI_MODE = "AI search";
  aiInfo: AiInfo | null = null;
  lines: any[] = [{ key: "", value: "" }];
  type: string;
  value: string = "";
  sqlQuery: string = "";
  graphqlText: string = "";
  // Set by <bx-graphql-editor (blockedChange)> when the document contains a
  // mutation or subscription: this mode only runs queries, so Apply/Find all
  // are disabled while it's true (and runGraphqlQuery() re-checks anyway).
  graphqlBlocked = false;
  graphqlEndpoint: string;
  generalSharedBucketObjects: BucketObject[] = [];
  userBucketObjects: BucketObject[] = [];
  pilotSharedBucketObjects: BucketObject[] = [];
  extractedElements: any[] = [];
  isAdmin: boolean = true;
  beopenUser: BeopenUser;
  userRoles: string[] = [];
  types: string[] = ["CSV", "JSON", "GeoJSON"];
  // Exists: the documents that have the field (any value), a key and no value ({ $exists: true } to the Query-Engine)
  // Number: a range of numbers; One of: comma-separated values ($in); Not equal; Contains / Starts with (any case);
  // Missing: the documents without the field ({ $exists: false }). See buildMongoQuery.
  valueTypes: FilterType[] = ["String", "Number", "One of", "Not equal", "Contains", "Starts with", "Date", "Exists", "Missing"];
  email: string | null = null;

  @Input() visibility!: string;
  @Output() extractedElementsChange = new EventEmitter<any[]>();
  @Output() generalSharedBucketObjectsChange = new EventEmitter<any[]>();
  @Output() pilotSharedBucketObjectsChange = new EventEmitter<any[]>();
  @Output() userBucketObjectsChange = new EventEmitter<any[]>();
  // true while a query is in flight, false once it has answered, failed or
  // been cancelled - HomeComponent fades the previous results meanwhile.
  @Output() loadingChange = new EventEmitter<boolean>();

  // Which button started the query in flight (it shows the spinner), or null
  // when nothing is running. Both buttons are disabled while it's set, so a
  // slow answer can't be "fixed" by clicking again and stacking requests.
  // 'more' = "Load more results" (loadMoreResults): the results on screen stay as they are (no loadingChange).
  loading: 'query' | 'all' | 'more' | null = null;

  // Advanced search answers one page at a time: the request of the results on screen and whether there are more
  // after them ("Load more results", see loadMoreResults). Emitted so that HomeComponent shows the button.
  hasMoreResults = false;
  @Output() hasMoreResultsChange = new EventEmitter<boolean>();
  // next: the skip of each collection with more results (the answer's `next`); collections: those searched
  private resultsRequest?: { mongoQuery: any; type: string; visibility: string; kind: 'query' | 'all'; page: ResultsPage; collections?: string[]; next?: Record<string, number>; nextRows?: Record<string, number>; unwrap?: UnwrapOptions; advanced?: AdvancedOptions };

  // Advanced search: the arrays of the results unwrapped by the Query-Engine (one result per element, see
  // UnwrapOptions); onlyArrayOfObjects: the arrays of values left as they are
  unwrap = false;
  unwrapOnlyArrayOfObjects = false;
  // the level to unwrap (dotted path, e.g. data or data.items); empty: the top of the documents
  unwrapPath = '';
  // the fields of the results (see ResultFields): select / extract / narrow, and comma-separated dotted paths (b.c, b.e)
  readonly fieldsModes: ResultFieldsMode[] = ['select', 'extract', 'narrow'];
  fieldsMode: ResultFieldsMode = 'select';
  fieldsPaths = '';

  /** The paths of fieldsPaths, trimmed, without the empty ones. */
  get fieldsList(): string[] {
    return this.fieldsPaths.split(',').map(path => path.trim()).filter(path => path);
  }

  setFieldsMode(mode: ResultFieldsMode): void {
    this.fieldsMode = mode;
    this.refreshSnippet();
  }

  /** The unwrap / extract options of a request (Advanced search only, the list of documents). */
  get unwrapOptions(): UnwrapOptions | undefined {
    const paths = this.fieldsList;
    if (this.mode !== "Advanced search" || this.aggregating || (!this.unwrap && !paths.length)) return undefined;
    const path = this.unwrapPath.trim();
    const unwrap: UnwrapOptions = this.unwrap
      ? { unwrap: true, onlyArrayOfObjects: this.unwrapOnlyArrayOfObjects, ...(path ? { path } : {}) }
      : { unwrap: false };
    return paths.length ? { ...unwrap, fields: { mode: this.fieldsMode, paths } } : unwrap;
  }

  /**
   * An unwrapped result (unWrappedFrom): the prefix of the fields of its document, the most "../" among its fields
   * (one for the top of the document, more with an unwrap path), and the name of the document ("?" if none).
   */
  static unwrappedDocument(obj: any): { prefix: string; name: string } {
    let depth = 1;
    for (const key of Object.keys(obj)) {
      const ups = key.match(/^(\.\.\/)+/)?.[0].length ?? 0;
      depth = Math.max(depth, ups / 3);
    }
    const prefix = '../'.repeat(depth);
    return { prefix, name: String(obj[prefix + 'name'] ?? obj[prefix + '_id'] ?? '?') };
  }

  /** An extracted result (?extract): its document (name, sourceId or source of onTopLevel), the array, the path. */
  static extractedName(obj: any): string {
    const top = obj.onTopLevel ?? {};
    const doc = String(top.name ?? top.sourceId ?? top.source ?? '?');
    return [doc, ...(typeof obj.unWrappedFrom === 'string' ? [obj.unWrappedFrom] : []), obj.extractedFrom].join(' › ');
  }

  /** The `record` of a MinIO file: its metadata (it has bucketName), not data. */
  static isFileMetadata(record: any): boolean {
    return record !== null && typeof record === 'object' && !Array.isArray(record) && record.bucketName !== undefined;
  }

  // ---- Advanced search: the output - the documents (with their sort), or instead of them an aggregation of the
  // documents found: count, distinct values of a field, statistics, an aggregation pipeline (Query-Engine
  // services/aggregate.js). Offered only by a Query-Engine that says which aggregations it has (GET /api/collections
  // "aggregations"; pipeline only if it allows it): with an older one, none of this is shown nor sent.
  output: 'documents' | AggregateType = 'documents';
  // the sort of the documents: dotted paths, comma-separated, "-" before (or " desc" after) for descending
  sortText = '';
  distinctField = '';
  distinctSort: 'count' | 'value' = 'count';
  // values / groups at most (empty: the default of the Query-Engine)
  aggregateLimit: number | null = null;
  // stats: the fields to group by, comma-separated (none: one group of all the documents), and the measures, op(field)
  statsBy = '';
  statsMeasures = '';
  statsSortBy = 'count';
  statsOrder: 'asc' | 'desc' = 'desc';
  // pipeline: a JSON list of stages
  pipelineText = '';
  // fields: at most so many documents per collection (empty: the default of the Query-Engine); sample: how many
  fieldsDocuments: number | null = null;
  sampleSize: number | null = null;
  // the filters: every one (default) or at least one (body.match "any"); sameElement: the filters on <path>.<...> on
  // the same element of the array at that path (body.sameElement). A Query-Engine with them: see supportsFilterOptions
  matchAny = false;
  sameElement = '';
  readonly distinctSorts: ('count' | 'value')[] = ['count', 'value'];
  readonly pipelinePlaceholder = '[\n  { "$match": { "value": { "$gt": 0 } } },\n  { "$group": { "_id": "$dimensions.geo", "total": { "$sum": "$value" } } },\n  { "$sort": { "total": -1 } }\n]';
  readonly orders: ('asc' | 'desc')[] = ['asc', 'desc'];

  /** The outputs offered ([] with a Query-Engine without aggregations: the block is not shown). */
  get outputs(): ('documents' | AggregateType)[] {
    const types = this.beopenAPI.aggregationTypes;
    return types.length ? ['documents', ...types] : [];
  }

  /** The Query-Engine has match / sameElement (the same version that offers the fields of the documents). */
  get supportsFilterOptions(): boolean {
    return this.beopenAPI.aggregationTypes.includes('fields');
  }

  setMatchAny(any: boolean): void {
    this.matchAny = any;
    this.refreshSnippet();
  }

  /** match / sameElement of the form, for the request (nothing with an older Query-Engine). */
  private get filterOptions(): AdvancedOptions {
    if (this.mode !== 'Advanced search' || !this.supportsFilterOptions) return {};
    const sameElement = this.sameElement.trim();
    return { ...(this.matchAny ? { match: 'any' as const } : {}), ...(sameElement ? { sameElement } : {}) };
  }

  /** Advanced search with an aggregation instead of the documents (no page, unwrap, fields of the results, sort). */
  get aggregating(): boolean {
    return this.mode === 'Advanced search' && this.output !== 'documents' && this.outputs.includes(this.output);
  }

  setOutput(output: 'documents' | AggregateType): void {
    this.output = output;
    this.refreshSnippet();
  }

  setDistinctSort(sort: 'count' | 'value'): void {
    this.distinctSort = sort;
    this.refreshSnippet();
  }

  setStatsOrder(order: 'asc' | 'desc'): void {
    this.statsOrder = order;
    this.refreshSnippet();
  }

  /** Comma-separated text: the items, trimmed, without the empty ones. */
  static listOf(text: string): string[] {
    return (text || '').split(',').map(item => item.trim()).filter(item => item);
  }

  /** "dimensions.time desc, -value, source": the sort of the documents ("-" before or " desc" after: descending). */
  static parseSort(text: string): SortField[] {
    return QueryEngineComponent.listOf(text).map(item => {
      let field = item, order: 'asc' | 'desc' = 'asc';
      if (field.startsWith('-')) {
        field = field.slice(1).trim();
        order = 'desc';
      }
      const suffix = field.match(/\s+(asc|desc)$/i);
      if (suffix) {
        field = field.slice(0, suffix.index).trim();
        order = suffix[1].toLowerCase() as 'asc' | 'desc';
      }
      return { field, order };
    }).filter(item => item.field);
  }

  /**
   * "avg(value), max(value)": the measures of the statistics, sum / avg / min / max / stdDev / distinct (count is always
   * there: "count" is accepted and left out).
   */
  static parseMeasures(text: string): { measures: { op: AggregateOp; field: string }[]; invalid?: string } {
    const measures: { op: AggregateOp; field: string }[] = [];
    const ops: Record<string, AggregateOp> = { sum: 'sum', avg: 'avg', min: 'min', max: 'max', stddev: 'stdDev', distinct: 'distinct' };
    for (const item of QueryEngineComponent.listOf(text)) {
      if (/^count(\s*\(\s*\))?$/i.test(item)) continue;
      const match = item.match(/^(sum|avg|min|max|stddev|distinct)\s*\(\s*([^()\s]+)\s*\)$/i);
      if (!match) return { measures, invalid: item };
      measures.push({ op: ops[match[1].toLowerCase()], field: match[2] });
    }
    return { measures };
  }

  /** The time zone of the browser: the periods of the statistics (created:day...) are its days. */
  static browserTimeZone(): string | undefined {
    try {
      return Intl.DateTimeFormat().resolvedOptions().timeZone || undefined;
    } catch {
      return undefined;
    }
  }

  /** What the statistics can be sorted by: count, a field of "group by", a measure. */
  get statsSortOptions(): string[] {
    const { measures } = QueryEngineComponent.parseMeasures(this.statsMeasures);
    return [...new Set(['count', ...QueryEngineComponent.listOf(this.statsBy), ...measures.map(m => `${m.op}(${m.field})`)])];
  }

  /**
   * The sort of the documents or the aggregation of the form, as the Query-Engine wants them (Advanced search only);
   * error: what is missing or wrong in the form (nothing is sent).
   */
  get advancedRequest(): { options?: AdvancedOptions; error?: string } {
    if (this.mode !== 'Advanced search' || !this.outputs.length) return {};
    const output = this.outputRequest;
    if (output.error) return output;
    const options = { ...(output.options || {}), ...this.filterOptions };
    return Object.keys(options).length ? { options } : {};
  }

  /** The sort of the documents or the aggregation of the form (see advancedRequest). */
  private get outputRequest(): { options?: AdvancedOptions; error?: string } {
    const limit = Number.isInteger(this.aggregateLimit) && (this.aggregateLimit as number) > 0 ? { limit: this.aggregateLimit as number } : {};
    switch (this.aggregating ? this.output : 'documents') {
      case 'count':
        return { options: { aggregate: { type: 'count' } } };
      case 'distinct': {
        const field = this.distinctField.trim();
        if (!field) return { error: this.tr('Aggregate field needed') };
        return { options: { aggregate: { type: 'distinct', field, sort: this.distinctSort, ...limit } } };
      }
      case 'stats': {
        const { measures, invalid } = QueryEngineComponent.parseMeasures(this.statsMeasures);
        if (invalid) return { error: this.tr('Aggregate measure invalid', { measure: invalid }) };
        const options = this.statsSortOptions;
        const sortBy = options.includes(this.statsSortBy) ? this.statsSortBy : 'count';
        const by = QueryEngineComponent.listOf(this.statsBy);
        // a field by period (created:day): the days, weeks... of the browser
        const zone = by.some(b => /:(day|week|month|year)$/.test(b)) ? QueryEngineComponent.browserTimeZone() : undefined;
        return { options: { aggregate: { type: 'stats', by, measures, sort: { by: sortBy, order: this.statsOrder }, ...limit, ...(zone ? { timezone: zone } : {}) } } };
      }
      case 'fields': {
        const documents = Number.isInteger(this.fieldsDocuments) && (this.fieldsDocuments as number) > 0 ? { documents: this.fieldsDocuments as number } : {};
        return { options: { aggregate: { type: 'fields', ...documents, ...limit } } };
      }
      case 'sample': {
        const size = Number.isInteger(this.sampleSize) && (this.sampleSize as number) > 0 ? { size: this.sampleSize as number } : {};
        return { options: { aggregate: { type: 'sample', ...size } } };
      }
      case 'pipeline': {
        let stages: any;
        try {
          stages = JSON.parse(this.pipelineText);
        } catch (error: any) {
          return { error: this.tr('Aggregate pipeline not JSON', { message: error?.message ?? '' }) };
        }
        if (!Array.isArray(stages) || !stages.length) return { error: this.tr('Aggregate pipeline not a list') };
        return { options: { aggregate: { type: 'pipeline', stages } } };
      }
      default: {
        const sort = QueryEngineComponent.parseSort(this.sortText);
        return sort.length ? { options: { sort } } : {};
      }
    }
  }

  toggleUnwrap(): void {
    this.unwrap = !this.unwrap;
    this.refreshSnippet();
  }

  toggleUnwrapOnlyArrayOfObjects(): void {
    this.unwrapOnlyArrayOfObjects = !this.unwrapOnlyArrayOfObjects;
    this.refreshSnippet();
  }

  // ---- Collections searched: one per Source-Connector connector (api: Sources, orion: Datapoints, minio: Files, and
  // the others the Query-Engine declares, e.g. sql: Databases).
  // The Query-Engine says which ones exist (GET /api/collections), in its order; the labels come from config.json
  // ("collectionLabels"), the user chooses with the "Search in" pills - remembered in this browser. Until the user
  // chooses, the selected ones are the Query-Engine's defaults (queryOptions.defaultCollections). An older
  // Query-Engine without collections: no choice shown, nothing sent.
  static readonly COLLECTIONS_STORAGE_KEY = 'qe.selectedCollections';
  // the ones always there, selected until the Query-Engine answers (an older one: no choice, nothing sent)
  static readonly ALL_COLLECTIONS = ['api', 'orion', 'minio'];
  collectionOptions: (CollectionInfo & { label: string })[] = [];
  // the user's choice in this browser, or null if never chosen
  private readonly savedCollections = QueryEngineComponent.readSelectedCollections();
  selectedCollections: string[] = this.savedCollections ?? [...QueryEngineComponent.ALL_COLLECTIONS];
  // Seconds since the query started, shown next to the buttons once the
  // answer is taking a while ("Waiting for the query engine... 4 s").
  loadingSeconds = 0;
  private pendingQuery?: Subscription;
  private loadingTimer?: ReturnType<typeof setInterval>;

  // The action row (Apply Query / Find all / loading status) is
  // position: sticky at the bottom of the window, so with a long form (the
  // intro open, several Advanced search filters) the buttons stay reachable
  // instead of ending up below the fold. `actionsStuck` is true while it is
  // actually floating over the form - i.e. the end of the panel is below the
  // visible area, watched through a 1px sentinel at the panel's very bottom -
  // and only then the row gets its top border and shadow. Emitted so that
  // HomeComponent can lift its "N results below" pill above the row.
  @ViewChild('panelEnd', { static: true }) panelEnd!: ElementRef<HTMLElement>;
  @Output() actionsStuckChange = new EventEmitter<boolean>();
  actionsStuck = false;
  private stuckObserver?: IntersectionObserver;

  // The key / value autocompletes read their suggestions themselves, one page at a time; the first page of keys
  // and of values is read once here, so that a click on an empty field shows it at once (see preloadSuggestions).
  preloadedKeys?: Promise<SuggestionsPage<string>>;
  preloadedValues?: Promise<SuggestionsPage<string>>;
  // Keys whose values are not suggested (not indexed for some sources, e.g. the datapoints' `value`): the row warns.
  keysWithValuesNotSuggested = new Set<string>();
  valueVerified = [];
  keyVerified = [];

  // "Generate curl / fetch / axios" dialog: the request the current form would send, as code.
  readonly snippetLangs = SNIPPET_LANGS;
  snippetOpen = false;
  snippetLang: SnippetLang = 'curl';
  snippetCode = '';
  // Advanced search only: the request of "Find all" (no filters) instead of "Apply Query".
  snippetFindAll = false;
  // Off by default: a snippet with a real token is a credential, easy to paste in a chat or a ticket.
  snippetIncludeToken = false;
  snippetCopied = false;
  private snippetCopiedTimer?: ReturnType<typeof setTimeout>;
  // Same condition TokenInterceptor uses to add the Authorization header.
  authEnabled = false;

  // Advanced search: the ready searches of config.json ("presetSearches"), shown as buttons above the filters, by group
  // in the layouts but "buttons" (config.json "presetSearchesLayout"); openGroup: the group opened (groups / expand)
  presetSearches: PresetSearch[] = [];
  presetGroups: PresetGroup[] = [];
  openGroup: number | null = null;
  readonly presetLayouts = PRESET_LAYOUTS;
  // the layout of config.json, and the one chosen by the user (logged in only, remembered in this browser)
  private configPresetLayout: PresetLayout = 'buttons';
  private presetLayoutChoice: PresetLayout | null = QueryEngineComponent.readPresetLayoutChoice();
  static readonly PRESET_LAYOUT_STORAGE_KEY = 'qe.presetSearchesLayout';
  // someone logged in: the layout switch is shown, and the layout chosen applies
  loggedIn = false;
  private authenticatedSub?: Subscription;

  // Simple search: what the configuration leaves out (shown under the search field) - see QueryWarning.
  simpleSearchLimits: QueryWarning[] = [];
  private queryWarningsSub?: Subscription;

  constructor(
    private zone: NgZone,
    private beopenAPI: BeopenAPIService,
    public translation: TranslateService,
    private toastService: ToastService,
    private router: Router,
    private sharedService: SharedService,
    private dataSpaceService: DataSpaceService,
    private auth: AuthService,
    private configService: ConfigService,
    private host: ElementRef<HTMLElement>,
    private route?: ActivatedRoute
  ) {
    this.authEnabled = !!this.configService.getSettings('enableAuthentication', false);
    this.presetSearches = QueryEngineComponent.readPresetSearches(this.configService.getSettings('presetSearches', []));
    const layout = this.configService.getSettings('presetSearchesLayout', 'buttons');
    this.configPresetLayout = PRESET_LAYOUTS.includes(layout) ? layout : 'buttons';
    this.presetGroups = QueryEngineComponent.groupPresets(this.presetSearches);
    this.form = new UntypedFormGroup({
      mode: new UntypedFormControl(this.modes[1])
    });
    this.graphqlEndpoint = this.beopenAPI.graphqlEndpoint;
  }

  stringify(value) {
    if (typeof value == "string")
      return value;
    return JSON.stringify(value);
  }

  async ngOnInit(): Promise<void> {
    this.authenticatedSub = this.auth.authenticated$?.subscribe(loggedIn => {
      if (loggedIn !== this.loggedIn) this.openGroup = null;
      this.loggedIn = loggedIn;
      this.refreshModes();
    });
    // the AI search: a fifth mode only when the Query-Engine has it on
    void this.beopenAPI.getAiInfo?.().then(info => {
      this.aiInfo = info;
      this.refreshModes();
    });
    this.applyLinkFilters();
    this.getUser();
    this.loadQueryExamples();
    const collections = this.beopenAPI.getCollections().then(list => {
      this.collectionOptions = list.map(c => ({ ...c, label: this.beopenAPI.collectionLabel(c.id) }));
      this.collectionsLoaded = true;
      // an older Query-Engine, and the suggestions already read with a saved choice: again, without it
      if (!list.length && this.savedCollections) {
        this.preloadSuggestions();
        this.loadKeysWithValuesNotSuggested();
      }
      // never chosen in this browser: the Query-Engine's defaults (all of them if it doesn't say)
      if (!this.savedCollections && list.length)
        this.selectedCollections = list.filter(c => c.default !== undefined ? c.default : true).map(c => c.id);
    });
    // the suggestions follow the selection: with a saved choice they can be read at once, else after the defaults
    if (!this.savedCollections)
      await collections;
    this.preloadSuggestions();
    this.loadKeysWithValuesNotSuggested();
    this.beopenAPI.getSimpleSearchLimits().then(warnings => this.simpleSearchLimits = warnings.filter(w => w.kind === "config"));
    // the configuration ones are already listed under the field: only what happened during the query
    this.queryWarningsSub = this.beopenAPI.queryWarnings$.subscribe(warnings => {
      const runtime = warnings.filter(w => w.kind === "runtime");
      if (runtime.length)
        this.createToastr('warning', this.tr("Simple search incomplete"), runtime.map(w => this.warningText(w)).join(" — "));
    });
  }

  /**
   * A link to a ready Advanced search: ?key=<key>&value=<value>, repeated for more filters
   * (?key=a&value=1&key=b&value=2, paired in order). Only fills the filters: the search starts with Apply Query.
   * The values must be URL-encoded (encodeURIComponent): a url used as value contains "&", "#", "+"... that would
   * otherwise end the value or (the "+") become a space.
   */
  private applyLinkFilters(): void {
    const params = this.route?.snapshot?.queryParamMap;
    const keys = params?.getAll('key') ?? [];
    if (!keys.some(key => key)) return;
    const values = params!.getAll('value');
    this.fillFilters(keys.map((key, i) => ({ key, type: 'String' as const, value: values[i] ?? '' })));
  }

  /**
   * Tooltip of a ready search button: its full name (the button may cut it), then a line per filter:
   * key = value, key: from → to (or ≥ from / < to, a single bound), key: exists; then its result fields (Narrow: b.c).
   */
  presetTitle(preset: PresetSearch): string {
    const describe = (f: PresetFilter): string => {
      if (f.type === 'Exists') return `${f.key}: ${this.tr('Field exists')}`;
      if (f.type === 'Missing') return `${f.key}: ${this.tr('Field missing')}`;
      if (f.type === 'Number')
        return f.min !== undefined && f.max !== undefined ? `${f.min} ≤ ${f.key} ≤ ${f.max}` : f.min !== undefined ? `${f.key} ≥ ${f.min}` : `${f.key} ≤ ${f.max}`;
      if (f.type !== 'String' && f.type !== 'Date') return `${f.key} ${this.tr('Value type ' + f.type).toLowerCase()} ${f.value}`;
      if (f.type === 'Date') {
        const utc = f.utc ? ' (UTC)' : '';
        if (f.from && f.to) return `${f.key}: ${f.from} → ${f.to}${utc}`;
        return f.from ? `${f.key} ≥ ${f.from}${utc}` : `${f.key} < ${f.to}${utc}`;
      }
      return `${f.key} = ${f.value}`;
    };
    const fields = preset.fields ? [`${this.tr('Result fields ' + preset.fields.mode)}: ${preset.fields.paths.join(', ')}`] : [];
    const r = preset.result;
    const result = r && r.output !== 'documents' ? [`${this.tr('Aggregate output')}: ${this.tr('Aggregate output ' + r.output)}`] : r?.sortText ? [`${this.tr('Aggregate sort by')}: ${r.sortText}`] : [];
    const collections = preset.collections ? [`${this.tr('Search in')}: ${preset.collections.map(id => this.beopenAPI.collectionLabel(id)).join(', ')}`] : [];
    return [preset.label, ...preset.filters.map(describe), ...fields, ...result, ...collections].join('\n');
  }

  /**
   * The ready search whose filters and result fields are the ones in the form (green, like the GraphQL / SQL
   * examples): a button without fields only while no field is typed.
   */
  isPresetActive(preset: PresetSearch): boolean {
    const paths = this.fieldsList;
    const sameFields = preset.fields
      ? this.fieldsMode === preset.fields.mode && paths.join(',') === preset.fields.paths.join(',')
      : !paths.length;
    const sameResult = JSON.stringify(this.currentResultState()) === JSON.stringify(preset.result ?? QueryEngineComponent.resultState());
    // its collections: those of the button selected (those the Query-Engine has), no other
    const wanted = preset.collections ? this.presetCollections(preset.collections) : undefined;
    const sameCollections = !wanted || (wanted.length === this.selectedCollections.length && wanted.every(id => this.selectedCollections.includes(id)));
    return sameFields && sameResult && sameCollections && this.lines.length === preset.filters.length && preset.filters.every((f, i) => {
      const l = this.lines[i];
      if (l.key !== f.key) return false;
      if (f.type === 'Exists' || f.type === 'Missing') return l.type === f.type;
      if (f.type === 'Date')
        return l.type === 'Date' && (l.from || '') === QueryEngineComponent.dateInput(f.from) && (l.to || '') === QueryEngineComponent.dateInput(f.to) && !!l.utc === !!f.utc;
      if (f.type === 'Number')
        return l.type === 'Number' && String(l.min ?? '') === (f.min ?? '') && String(l.max ?? '') === (f.max ?? '');
      if (f.type === 'String') return this.usesValue(l.type) && (l.type ?? 'String') === 'String' && l.value === f.value;
      return l.type === f.type && l.value === f.value;
    });
  }

  /**
   * A button of the ready searches: fills the filters like a link does (the search starts with Apply Query), and the
   * result fields: those of the button, or none (the fields typed before are cleared).
   */
  applyPresetSearch(preset: PresetSearch): void {
    this.fillFilters(preset.filters);
    if (preset.fields)
      this.fieldsMode = preset.fields.mode;
    this.fieldsPaths = preset.fields ? preset.fields.paths.join(', ') : '';
    // the output and the filter options of the button, or the defaults
    Object.assign(this, preset.result ?? QueryEngineComponent.resultState());
    if (preset.collections)
      this.selectPresetCollections(preset);
    this.refreshSnippet();
  }

  /** The collections of a ready search that the Query-Engine has (all of them until it has answered). */
  private presetCollections(ids: string[]): string[] {
    return this.collectionOptions.length ? ids.filter(id => this.collectionOptions.some(c => c.id === id)) : ids;
  }

  /**
   * The collections of a ready search selected in "Search in", in the order of the pills; not remembered in the browser
   * (the user's own choice stays the one saved). None of them in the Query-Engine: the selection unchanged, a warning.
   */
  private selectPresetCollections(preset: PresetSearch): void {
    const ids = this.presetCollections(preset.collections!);
    if (!ids.length) {
      this.createToastr('warning', this.tr('Preset collections missing'), preset.collections!.join(', '));
      return;
    }
    const order = this.collectionOptions.map(c => c.id);
    const sorted = [...order.filter(id => ids.includes(id)), ...ids.filter(id => !order.includes(id))];
    if (sorted.join(',') === this.selectedCollections.join(',')) return;
    this.selectedCollections = sorted;
    // the suggestions follow the collections
    this.preloadSuggestions();
    this.loadKeysWithValuesNotSuggested();
  }

  /** The output and filter options of the form, as a ready search sets them (see ResultState). */
  currentResultState(): ResultState {
    return {
      output: this.output, sortText: this.sortText, distinctField: this.distinctField, distinctSort: this.distinctSort,
      aggregateLimit: this.aggregateLimit ?? null, statsBy: this.statsBy, statsMeasures: this.statsMeasures, statsSortBy: this.statsSortBy,
      statsOrder: this.statsOrder, pipelineText: this.pipelineText, fieldsDocuments: this.fieldsDocuments ?? null,
      sampleSize: this.sampleSize ?? null, matchAny: this.matchAny, sameElement: this.sameElement,
    };
  }

  /**
   * The state of a ready search from config.json: "result": { "type": "documents" | "count" | "distinct" | "stats" |
   * "fields" | "sample" | "pipeline", and its options: documents "sort" ("-created, value" or a list); distinct "field",
   * "sort" ("count" | "value"), "limit"; stats "by" and "measures" (text or lists: "created:day", "avg(value)"), "sort"
   * (count, a field of by or a measure), "order" ("asc" | "desc"), "limit"; fields "documents", "limit"; sample "size";
   * pipeline "stages" (a list) }; "match": "any" (at least one filter), "sameElement": "data". None: the defaults.
   */
  static resultState(result?: any, match?: any, sameElement?: any): ResultState {
    const r = result && typeof result === 'object' && !Array.isArray(result) ? result : {};
    const outputs = ['documents', 'count', 'distinct', 'stats', 'fields', 'sample', 'pipeline'];
    const output = outputs.includes(r.type) ? r.type : 'documents';
    const text = (v: any): string => Array.isArray(v)
      ? v.map(item => item && typeof item === 'object' ? (item.op ? `${item.op}(${item.field})` : item.period ? `${item.field}:${item.period}` : '') : String(item)).filter(t => t).join(', ')
      : typeof v === 'string' ? v : '';
    const int = (v: any): number | null => Number.isInteger(Number(v)) && Number(v) > 0 && v !== '' && v !== null ? Number(v) : null;
    return {
      output,
      sortText: output === 'documents' ? text(r.sort) : '',
      distinctField: output === 'distinct' && typeof r.field === 'string' ? r.field : '',
      distinctSort: output === 'distinct' && r.sort === 'value' ? 'value' : 'count',
      aggregateLimit: int(r.limit),
      statsBy: output === 'stats' ? text(r.by) : '',
      statsMeasures: output === 'stats' ? text(r.measures) : '',
      statsSortBy: output === 'stats' && typeof r.sort === 'string' && r.sort ? r.sort : 'count',
      statsOrder: output === 'stats' && r.order === 'asc' ? 'asc' : 'desc',
      pipelineText: output === 'pipeline' && Array.isArray(r.stages) ? JSON.stringify(r.stages, null, 2) : '',
      fieldsDocuments: output === 'fields' ? int(r.documents) : null,
      sampleSize: output === 'sample' ? int(r.size) : null,
      matchAny: match === 'any',
      sameElement: typeof sameElement === 'string' ? sameElement.trim() : '',
    };
  }

  /** Advanced search with these filters (the ones without a key left out). */
  private fillFilters(filters: PresetFilter[]): void {
    const lines = filters.filter(f => f.key).map(f =>
      f.type === 'Date' ? { key: f.key, value: '', type: 'Date', from: QueryEngineComponent.dateInput(f.from), to: QueryEngineComponent.dateInput(f.to), utc: !!f.utc }
        : f.type === 'Exists' || f.type === 'Missing' ? { key: f.key, value: '', type: f.type }
          : f.type === 'Number' ? { key: f.key, value: '', type: 'Number', min: f.min ?? '', max: f.max ?? '' }
            : { key: f.key, value: f.value ?? '', type: f.type ?? 'String' });
    if (!lines.length) return;
    this.form.get('mode')!.setValue('Advanced search');
    // New objects: the @for tracks them by identity, so the rows (and their autocompletes) are re-created
    this.lines = lines;
  }

  /**
   * config.json "presetSearches": [{ "label": "...", "filters": [...] }, ...], a filter being one of
   *   { "key": "...", "value": "..." }                                   a value (String)
   *   { "key": "...", "from": "2026-01-01", "to": "2026-02-01" }         a date range (Date): from included, to
   *                                                                      excluded, one bound is enough; UTC unless
   *                                                                      "utc": false (the time zone of the browser)
   *   { "key": "...", "exists": true }                                   the field is there, any value (Exists)
   *   { "key": "...", "exists": false }                                  the field is not there (Missing)
   *   { "key": "...", "min": 10, "max": 100 }                            a range of numbers, one bound is enough (Number)
   *   { "key": "...", "in": ["IT", "FR"] } (or "IT, FR")                 one of these values (One of)
   *   { "key": "...", "not": "..." }                                     any value but this one (Not equal)
   *   { "key": "...", "contains": "..." } / { "startsWith": "..." }      text, any case (Contains / Starts with)
   * and optionally "fields": { "mode": "select" | "extract" | "narrow", "paths": ["b.c", ...] } (or "paths": "b.c, b.e"),
   * the fields of the results (see ResultFields); an unknown mode or no path: no fields; "group": "..." its group.
   * A group can also hold its searches: { "group": "...", "searches": [{ "label": ..., "filters": ... }, ...] }.
   * "result", "match", "sameElement": the output and the filter options (see resultState).
   * "collections": ["orion"] (or "api, orion"): the collections it searches, selected in "Search in" by the button (not
   * remembered as the user's choice); none: the ones selected. A group can give them to all its searches.
   * Entries without a label or without a filter with a key are left out; values are kept as text.
   */
  static readPresetSearches(setting: unknown): PresetSearch[] {
    if (!Array.isArray(setting)) return [];
    const text = (v: any): string | undefined => v === undefined || v === null || v === '' ? undefined : String(v);
    const groupOf = (v: any): string | undefined => typeof v === 'string' && v.trim() ? v.trim() : undefined;
    // a group with its searches: each one with that group
    const flat = setting.flatMap((entry: any) => Array.isArray(entry?.searches)
      ? entry.searches.map((preset: any) => ({ ...preset, group: groupOf(entry.group), collections: preset?.collections ?? entry.collections }))
      : [entry]);
    const collectionsOf = (v: any): string[] => [...new Set((Array.isArray(v) ? v : typeof v === 'string' ? v.split(',') : [])
      .filter((id: any) => typeof id === 'string').map((id: string) => id.trim()).filter((id: string) => id))] as string[];
    return flat
      .map((preset: any) => ({
        label: typeof preset?.label === 'string' ? preset.label.trim() : '',
        filters: (Array.isArray(preset?.filters) ? preset.filters : [])
          .filter((f: any) => typeof f?.key === 'string' && f.key)
          .map((f: any): PresetFilter | null => {
            if (f.exists === true || f.exists === 'true') return { key: f.key, type: 'Exists' };
            if (f.exists === false || f.exists === 'false') return { key: f.key, type: 'Missing' };
            if ('min' in f || 'max' in f) {
              const min = text(f.min), max = text(f.max);
              return min || max ? { key: f.key, type: 'Number', ...(min ? { min } : {}), ...(max ? { max } : {}) } : null;
            }
            if ('in' in f) {
              const value = Array.isArray(f.in) ? f.in.map((v: any) => String(v)).join(', ') : text(f.in);
              return value ? { key: f.key, type: 'One of', value } : null;
            }
            for (const [prop, type] of [['not', 'Not equal'], ['contains', 'Contains'], ['startsWith', 'Starts with']] as [string, FilterType][])
              if (prop in f) return text(f[prop]) !== undefined ? { key: f.key, type, value: String(f[prop]) } : null;
            if ('from' in f || 'to' in f) {
              const from = text(f.from), to = text(f.to);
              return from || to ? { key: f.key, type: 'Date', ...(from ? { from } : {}), ...(to ? { to } : {}), utc: f.utc !== false } : null;
            }
            return { key: f.key, type: 'String', value: f.value === undefined || f.value === null ? '' : String(f.value) };
          })
          .filter((f: PresetFilter | null): f is PresetFilter => !!f),
        ...QueryEngineComponent.readPresetFields(preset?.fields),
        ...(groupOf(preset?.group) ? { group: groupOf(preset.group) } : {}),
        ...(collectionsOf(preset?.collections).length ? { collections: collectionsOf(preset.collections) } : {}),
        ...(preset?.result !== undefined || preset?.match !== undefined || preset?.sameElement !== undefined
          ? { result: QueryEngineComponent.resultState(preset.result, preset.match, preset.sameElement) } : {}),
      }))
      .filter(preset => preset.label && preset.filters.length);
  }

  /** The layout of the ready searches: the one chosen by the user logged in, else the one of config.json. */
  get presetLayout(): PresetLayout {
    return this.loggedIn && this.presetLayoutChoice ? this.presetLayoutChoice : this.configPresetLayout;
  }

  /**
   * The user logged in chooses the layout of the ready searches: remembered in this browser; the one of config.json
   * is not remembered (the user follows it again, also when it changes).
   */
  setPresetLayout(layout: PresetLayout): void {
    if (!this.loggedIn || !PRESET_LAYOUTS.includes(layout)) return;
    this.presetLayoutChoice = layout === this.configPresetLayout ? null : layout;
    this.openGroup = null;
    try {
      if (this.presetLayoutChoice) localStorage.setItem(QueryEngineComponent.PRESET_LAYOUT_STORAGE_KEY, layout);
      else localStorage.removeItem(QueryEngineComponent.PRESET_LAYOUT_STORAGE_KEY);
    } catch {
      // not remembered - fine
    }
  }

  private static readPresetLayoutChoice(): PresetLayout | null {
    try {
      const saved = localStorage.getItem(QueryEngineComponent.PRESET_LAYOUT_STORAGE_KEY) as PresetLayout | null;
      return saved && PRESET_LAYOUTS.includes(saved) ? saved : null;
    } catch {
      return null;
    }
  }

  /** The groups of the ready searches, in the order of their first search; those without a group last ("other"). */
  static groupPresets(presets: PresetSearch[]): PresetGroup[] {
    const groups: PresetGroup[] = [];
    const other: PresetGroup = { name: '', other: true, presets: [] };
    for (const preset of presets) {
      if (!preset.group) {
        other.presets.push(preset);
        continue;
      }
      let group = groups.find(g => g.name === preset.group);
      if (!group) groups.push(group = { name: preset.group, other: false, presets: [] });
      group.presets.push(preset);
    }
    return other.presets.length ? [...groups, other] : groups;
  }

  /** The name of a group as shown. */
  groupLabel(group: PresetGroup): string {
    return group.other ? this.tr('Other searches') : group.name;
  }

  /** A group with the ready search whose filters are in the form. */
  isGroupActive(group: PresetGroup): boolean {
    return group.presets.some(preset => this.isPresetActive(preset));
  }

  /** groups / expand: opens a group (one at a time), or closes it. */
  toggleGroup(index: number): void {
    this.openGroup = this.openGroup === index ? null : index;
  }

  /** The "fields" of a ready search: { fields } or nothing (an unknown mode, no path). */
  private static readPresetFields(fields: any): { fields?: ResultFields } {
    const modes: ResultFieldsMode[] = ['select', 'extract', 'narrow'];
    if (!fields || typeof fields !== 'object' || !modes.includes(fields.mode)) return {};
    const paths = (Array.isArray(fields.paths) ? fields.paths : typeof fields.paths === 'string' ? fields.paths.split(',') : [])
      .filter((path: any) => typeof path === 'string')
      .map((path: string) => path.trim())
      .filter((path: string) => path);
    return paths.length ? { fields: { mode: fields.mode, paths } } : {};
  }

  /** A date of config.json (2026-01-01, or with a time) as the date fields of a Date filter take it (datetime-local). */
  static dateInput(value?: string): string {
    if (!value) return '';
    return /^\d{4}-\d{2}-\d{2}$/.test(value) ? value + 'T00:00' : value;
  }

  // ---- collections

  private static readSelectedCollections(): string[] | null {
    try {
      const saved = JSON.parse(localStorage.getItem(QueryEngineComponent.COLLECTIONS_STORAGE_KEY) ?? 'null');
      // any id (the other collections of the Query-Engine too, e.g. sql): the unknown ones are never searched
      // (collectionsFor keeps only those the Query-Engine lists)
      if (Array.isArray(saved))
        return [...new Set(saved.filter((id: unknown): id is string => typeof id === 'string' && !!id))];
    } catch {
      // not readable: as never chosen
    }
    return null;
  }

  isCollectionSelected(id: string): boolean {
    return this.selectedCollections.includes(id);
  }

  /** Labels of the collections not stored in MongoDB (toMongo false): GraphQL doesn't find their data (warned there). */
  get collectionsNotInMongo(): string[] {
    return this.collectionOptions.filter(c => !c.advancedSearch).map(c => c.label);
  }

  /** Labels of the collections not copied to PostgreSQL: the SQL queries don't find their data (warned in that mode). */
  get collectionsNotInSql(): string[] {
    return this.collectionOptions.filter(c => c.sql === false).map(c => c.label);
  }

  /**
   * Why a collection can't be chosen in the current mode (tooltip of its disabled pill): Simple search, disabled in
   * simpleSearchOptions; Advanced search, not stored in MongoDB (collections.<id>.toMongo false).
   */
  unavailableReason(c: CollectionInfo & { label?: string }, mode = this.mode): string {
    const key = mode === 'Simple search' ? 'Not searched by the Simple search reason' : mode === 'Advanced search' ? 'Not searched by the Advanced search reason' : 'Not searched by this mode';
    const text = this.tr(key, { collection: c.label ?? c.id });
    return text && text !== key ? text : this.tr('Not searched by this mode');
  }

  /** The collection is searched by the current mode (e.g. Orion is not in the Simple search unless configured). */
  collectionAvailable(c: CollectionInfo, mode = this.mode): boolean {
    return mode === 'Simple search' ? c.simpleSearch : c.advancedSearch;
  }

  toggleCollection(id: string): void {
    const selected = new Set(this.selectedCollections);
    if (selected.has(id)) selected.delete(id);
    else selected.add(id);
    // in the order of the Query-Engine (the pills), the ones it does not list (anymore) after them
    const order = this.collectionOptions.map(c => c.id);
    this.selectedCollections = [...order.filter(c => selected.has(c)), ...[...selected].filter(c => !order.includes(c))];
    try {
      localStorage.setItem(QueryEngineComponent.COLLECTIONS_STORAGE_KEY, JSON.stringify(this.selectedCollections));
    } catch {
      // not remembered - fine
    }
    // the suggestions follow the collections
    this.preloadSuggestions();
    this.loadKeysWithValuesNotSuggested();
  }

  /**
   * The collections a query of this mode searches: the selected ones that the mode can search. undefined (send
   * nothing, i.e. everything) with an older Query-Engine, or before GET /api/collections has answered.
   */
  collectionsFor(mode = this.mode): string[] | undefined {
    if (!this.collectionOptions.length) return undefined;
    return this.collectionOptions.filter(c => this.collectionAvailable(c, mode) && this.isCollectionSelected(c.id)).map(c => c.id);
  }

  /** Simple / Advanced / AI search with no collection to search: Apply Query and Find all (and the AI search) are disabled. */
  get noCollectionSelected(): boolean {
    return (this.mode === 'Simple search' || this.mode === 'Advanced search' || this.mode === QueryEngineComponent.AI_MODE) && this.collectionsFor()?.length === 0;
  }

  // ---- AI search (the fifth mode): a request in words -> a search proposed by an LLM, applied to the form of its mode

  /**
   * The AI search is a mode for a user who can use it: the Query-Engine has it on, and the user is logged in (or there is
   * no login). Left while it is the mode on screen: the first of the others.
   */
  private refreshModes(): void {
    const ai = QueryEngineComponent.AI_MODE;
    const on = !!this.aiInfo?.enabled && (!this.authEnabled || this.loggedIn);
    const has = this.modes.includes(ai);
    if (on && !has) this.modes = [...this.modes, ai];
    if (!on && has) {
      this.modes = this.modes.filter(m => m !== ai);
      if (this.mode === ai) this.setMode(this.modes[1]);
    }
  }

  /** The collections the AI search is told about: those of "Search in" (the same array while they do not change) */
  get aiCollections(): string[] | undefined {
    const next = this.collectionsFor(QueryEngineComponent.AI_MODE);
    if (JSON.stringify(next) !== JSON.stringify(this.aiCollectionsShown)) this.aiCollectionsShown = next;
    return this.aiCollectionsShown;
  }
  private aiCollectionsShown?: string[];

  /** A proposal in words, one line each: the filters as the ready searches show them, the text, the collections. */
  describeAiQuery = (query: AiQuery): string[] => {
    if (query.mode === 'simple') {
      const where = query.collections?.length ? [`${this.tr('Search in')}: ${query.collections.map(id => this.beopenAPI.collectionLabel(id)).join(', ')}`] : [];
      return [query.text, ...where];
    }
    if (query.mode !== 'advanced') return [];
    const [preset] = QueryEngineComponent.readPresetSearches([query.search]);
    // the first line of the title of a ready search is its label
    return preset ? this.presetTitle(preset).split('\n').slice(1) : [];
  };

  /**
   * The user took a proposal: it goes in the form of its search (as the buttons of the ready searches do, for the Advanced
   * search), and with `run` the search starts as if Apply Query was pressed. Without it the user looks at the form first.
   */
  applyAiQuery({ query, run }: AiApply): void {
    switch (query.mode) {
      case 'advanced': {
        const [preset] = QueryEngineComponent.readPresetSearches([query.search]);
        if (!preset) {
          this.createToastr('warning', this.tr('AI search'), this.tr('AI proposal not applied'));
          return;
        }
        this.setMode('Advanced search');
        this.applyPresetSearch(preset);
        break;
      }
      case 'simple':
        this.setMode('Simple search');
        this.value = query.text;
        if (query.collections?.length)
          this.selectPresetCollections({ label: '', filters: [], collections: query.collections });
        break;
      case 'sql':
        this.setMode('Query SQL');
        this.sqlQuery = query.sql;
        break;
      case 'graphql':
        this.setMode('Query GraphQL');
        this.graphqlText = query.query;
        break;
    }
    if (run) this.minioQuery(false);
    else this.createToastr('info', this.tr('AI search'), this.tr('AI proposal applied'));
  }

  /**
   * Collections of the suggestions (keys / values / entries): the selected ones - none selected, no suggestions.
   * undefined (all of them) with an older Query-Engine: it has no collections and shows no choice, so a choice saved
   * in this browser must not hide its suggestions.
   */
  get suggestionCollections(): string[] | undefined {
    return this.collectionsLoaded && !this.collectionOptions.length ? undefined : this.selectedCollections;
  }

  /**
   * File type of the suggestions: in Advanced search, the selected one (no file type: "object", the top-level fields
   * - what the search looks into); in the other modes, all of them.
   */
  get suggestionFormat(): string | undefined {
    return this.mode === "Advanced search" ? (this.type || "object") : undefined;
  }
  private collectionsLoaded = false;

  private loadKeysWithValuesNotSuggested(): void {
    this.beopenAPI.getKeysWithValuesNotIndexed(this.suggestionCollections).then(keys => this.keysWithValuesNotSuggested = new Set(keys));
  }

  /** First page of keys and of values, read before the user clicks a field (a failed read is read again later). */
  preloadSuggestions(): void {
    const preload = (read: () => Promise<SuggestionsPage<string>>) => {
      const page = read();
      page.catch(err => console.warn("Could not preload the suggestions", err));
      return page;
    };
    const collections = this.suggestionCollections;
    const format = this.suggestionFormat;
    this.preloadedKeys = preload(() => this.beopenAPI.getKeys("", 0, this.beopenAPI.suggestionsPageSize(), collections, format));
    this.preloadedValues = preload(() => this.beopenAPI.getValues("", 0, this.beopenAPI.suggestionsPageSize(), collections, format));
  }

  /** The row's key has values that are not suggested (they can still be typed and searched). */
  valuesNotSuggested(key: any): boolean {
    return typeof key === "string" && this.keysWithValuesNotSuggested.has(key);
  }

  /**
   * The current user (beopenUser, email). config.json "userFromToken": true (a standalone frontend, without the
   * dashboard): read from the access token of the login, no request - nobody logged in is not an error. Otherwise
   * (next to the dashboard) GET {userInfoBaseUrl}/api/user (or beopenApiBaseUrl, its old name), a toast when it
   * fails. Without a userInfoBaseUrl there is no such API: the user is read from the token as well.
   */
  getUser() {
    if (this.configService.getSettings('userFromToken', false) || !this.beopenAPI.userInfoBaseUrl) {
      this.auth.accessToken().pipe(take(1)).subscribe({
        next: (token: string | null) => {
          const user = QueryEngineComponent.userFromToken(token);
          this.beopenUser = user as BeopenUser;
          this.email = user?.email ?? null;
        },
        error: () => { /* no login: no user */ },
      });
    }
    else this.beopenAPI.getUser().subscribe(
      (beopenUser) => {
        this.beopenUser = beopenUser;
        this.email = beopenUser.email;
      },
      (err) => {
        console.warn("Could not load the current user", err);
        this.createToastr('warning', "Not logged in", "Could not load the current user.");
      }
    );

    this.sharedService.userRoles$.subscribe((u) => {
      this.userRoles = u || [];
    });

    if (this.userRoles.includes("admin")) {
      this.isAdmin = true;
    }
  }

  /** The user in the claims of an access token (JWT); undefined without a readable token. */
  static userFromToken(accessToken: any): Partial<BeopenUser> | undefined {
    if (typeof accessToken !== 'string' || accessToken.split('.').length < 2) return undefined;
    try {
      const base64 = accessToken.split('.')[1].replace(/-/g, '+').replace(/_/g, '/');
      const json = decodeURIComponent(Array.from(atob(base64.padEnd(base64.length + (4 - base64.length % 4) % 4, '=')),
        c => '%' + c.charCodeAt(0).toString(16).padStart(2, '0')).join(''));
      const claims = JSON.parse(json);
      if (!claims || typeof claims !== 'object') return undefined;
      return {
        id: claims.sub,
        username: claims.preferred_username ?? claims.username,
        email: claims.email,
        language: claims.locale,
        pilot: claims.pilot,
      };
    } catch {
      return undefined;
    }
  }

  get mode() {
    return this.form.get('mode').value;
  }

  // Small helpers for the pill/tab controls in the redesigned template -
  // they write to the exact same properties the rest of this component
  // (and minioQuery()) already reads, just from a (click) instead of an
  // nb-select's [(ngModel)].
  setMode(m: string): void {
    const format = this.suggestionFormat;
    this.form.get('mode').setValue(m);
    if (m === "Query GraphQL") this.loadGraphqlExamples();
    if (this.suggestionFormat !== format) this.preloadSuggestions(); // the suggestions follow the file type
  }

  setType(t: string): void {
    const format = this.suggestionFormat;
    this.type = t;
    if (this.suggestionFormat !== format) this.preloadSuggestions();
  }

  setItemType(item: any, t: string): void {
    item.type = t;
    this.refreshSnippet();
  }

  // the value types typed with the value autocomplete (no type: String)
  static readonly TEXT_VALUE_TYPES = ['String', 'Not equal', 'Contains', 'Starts with'];

  /** The filter has a value typed with the autocomplete (String, Not equal, Contains, Starts with). */
  usesValue(type: string | undefined): boolean {
    return !type || QueryEngineComponent.TEXT_VALUE_TYPES.includes(type);
  }

  /** A number typed in a field (undefined when empty or not a number). */
  static numberOf(value: any): number | undefined {
    if (value === undefined || value === null || value === '') return undefined;
    const n = Number(value);
    return Number.isFinite(n) ? n : undefined;
  }

  // a number written as text: also matched as a number (as the Query-Engine does for the String filters)
  static readonly NUMBER_TEXT = /^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$/;
  static textAndNumber(value: string): (string | number)[] {
    return QueryEngineComponent.NUMBER_TEXT.test(value.trim()) ? [value, Number(value)] : [value];
  }

  /** The text as a regular expression that matches it literally. */
  static escapeRegex(text: string): string {
    return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  }

  // ---- Demo: fills the form with a key/value pair that really exists in the backend

  demoLoading = false;
  // Used only when the backend can't offer a real pair (too many keys to list, nothing indexed, errors).
  private static readonly DEMO_FALLBACK = { key: "a", value: "a1" };
  // Technical fields added by the Source-Connector: valid keys, but poor examples - tried only as a last resort.
  private static readonly DEMO_TECHNICAL_KEYS = new Set(["source", "sourceId", "source_original", "sourceId_original", "datePolled", "record", "name", "_id", "id"]);
  private static readonly DEMO_MAX_KEYS_TRIED = 4;

  async demo(): Promise<void> {
    if (this.demoLoading) return;
    this.demoLoading = true;
    try {
      const pair = await this.pickDemoPair();
      const type = pair ? await this.pickDemoFormat(pair.key, pair.value) : "JSON";
      const { key, value } = pair || QueryEngineComponent.DEMO_FALLBACK;
      // New objects: the @for tracks them by identity, so the rows (and their autocompletes) are re-created
      // and show the new values.
      this.lines = [{ key, value, type: "String" }];
      this.value = value;
      this.setType(type);
    } finally {
      this.demoLoading = false;
    }
  }

  /**
   * A page of keys, then getEntries(key) for a few random ones (data keys first) until one has values: returns
   * that key and one of its values. null when the backend has nothing (or can't be read).
   */
  private async pickDemoPair(): Promise<{ key: string; value: string } | null> {
    let keys: string[];
    try {
      const read = () => this.beopenAPI.getKeys("", 0, this.beopenAPI.suggestionsPageSize(), this.suggestionCollections);
      const page = await (this.preloadedKeys ?? Promise.reject()).catch(read);
      keys = Array.from(new Set(page.items.filter(k => typeof k === "string" && k)));
      // the preloaded keys are of the current file type: none, those of every type (pickDemoFormat then selects
      // the file type of the pair)
      if (!keys.length && this.suggestionFormat !== undefined)
        keys = Array.from(new Set((await read()).items.filter(k => typeof k === "string" && k)));
    } catch {
      return null;
    }
    if (!keys.length) return null;

    const shuffle = (a: string[]) => a.map(v => [Math.random(), v] as [number, string]).sort((x, y) => x[0] - y[0]).map(([, v]) => v);
    const technical = QueryEngineComponent.DEMO_TECHNICAL_KEYS;
    const candidates = [...shuffle(keys.filter(k => !technical.has(k))), ...shuffle(keys.filter(k => technical.has(k)))]
      .slice(0, QueryEngineComponent.DEMO_MAX_KEYS_TRIED);

    for (const key of candidates) {
      let entries: any[];
      try {
        entries = (await this.beopenAPI.getEntries(key, "", 0, undefined, { key: true }, this.suggestionCollections)).items;
      } catch {
        continue;
      }
      // exact key (case insensitive on the backend): keep only this very key
      const values = (entries || [])
        .filter(e => e?.key === key && e.value !== undefined && e.value !== null && e.value !== "")
        .map(e => typeof e.value === "string" ? e.value : JSON.stringify(e.value));
      // short, plain values make a nicer example than whole JSON objects
      const nice = values.filter(v => v.length <= 80 && !/^[\[{]/.test(v));
      const pool = nice.length ? nice : values;
      if (pool.length) return { key, value: pool[Math.floor(Math.random() * pool.length)] };
    }
    return null;
  }

  /**
   * The format (file type pill) under which the pair actually finds results: entries come from CSV rows, JSON
   * arrays, GeoJSON properties or plain JSON objects (no format), and only the right one matches.
   */
  private async pickDemoFormat(key: string, value: string): Promise<string | undefined> {
    for (const format of ["JSON", "CSV", "GeoJSON", undefined]) {
      try {
        const result = await firstValueFrom(this.beopenAPI.minioQuery("Advanced search", value, { [key]: value }, "", this.visibility, format, { limit: 1, skip: 0 }, this.collectionsFor("Advanced search")));
        const items = Array.isArray(result) ? result : (result?.results || result?.data || result?.items || []);
        if (items.length) return format;
      } catch {
        // try the next format
      }
    }
    return "JSON";
  }

  minioQuery(all: Boolean) {
    if (this.loading || this.noCollectionSelected) {
      return;
    }
    if (this.mode === "Query GraphQL") {
      // GraphQL doesn't go through /api/query at all, and "find all" has no
      // meaning for it: both buttons just run the document in the editor.
      this.runGraphqlQuery(all ? 'all' : 'query');
      return;
    }
    const advanced = this.advancedRequest;
    if (advanced.error) {
      this.createToastr('danger', this.tr('Aggregate invalid'), advanced.error);
      return;
    }
    const aggregation = advanced.options?.aggregate;
    const mongoQuery = this.buildMongoQuery(all);
    const kind = all ? 'all' : 'query';
    // an aggregation: one answer, no pages
    const page = this.mode === "Advanced search" && !aggregation ? { limit: this.beopenAPI.advancedSearchPageSize(), skip: 0 } : undefined;
    const collections = this.collectionsFor();
    const unwrap = this.unwrapOptions;
    this.pendingQuery = this.track(kind, this.beopenAPI.minioQuery(this.mode, this.searchValue(all), mongoQuery, this.sqlQuery, this.visibility, this.type, page, collections, unwrap, advanced.options)).subscribe(queryResult => {
      this.resultsRequest = page ? { mongoQuery, type: this.type, visibility: this.visibility, kind, page, collections, next: queryResult?.next, nextRows: queryResult?.nextRows, unwrap, advanced: advanced.options } : undefined;
      if (aggregation)
        this.showAggregateResult(queryResult);
      else
        this.showQueryResult(queryResult, false);
    }, err => {
      console.error("Query error", err);
      this.createToastr('danger', "Error querying objects", err.error);
    });
  }

  /**
   * Advanced search: the next page of the query on screen, appended to its results. Same filters, file type,
   * visibility and collections as the first page, whatever the form says now: only the collections that have
   * more results, from where each one stopped (the answer's `next`).
   */
  loadMoreResults(): void {
    const request = this.resultsRequest;
    if (this.loading || !this.hasMoreResults || !request) {
      return;
    }
    const next = request.next && typeof request.next === 'object' && Object.keys(request.next).length ? request.next : undefined;
    // a Query-Engine without `next`: one skip for everything
    // unwrap: a document cut by the previous page goes on from its next row (nextRows)
    const nextRows = next && request.nextRows && typeof request.nextRows === 'object' && Object.keys(request.nextRows).length ? request.nextRows : undefined;
    const page: ResultsPage = next
      ? { limit: request.page.limit, skip: next, ...(nextRows ? { skipRows: nextRows } : {}) }
      : { limit: request.page.limit, skip: (typeof request.page.skip === 'number' ? request.page.skip : 0) + request.page.limit };
    const collections = next ? Object.keys(next) : request.collections;
    this.pendingQuery = this.track('more', this.beopenAPI.minioQuery("Advanced search", "", request.mongoQuery, "", request.visibility, request.type, page, collections, request.unwrap, request.advanced)).subscribe(queryResult => {
      if (this.resultsRequest !== request) return; // a new query was sent meanwhile
      request.page = page;
      request.next = queryResult?.next;
      request.nextRows = queryResult?.nextRows;
      this.showQueryResult(queryResult, true);
    }, err => {
      console.error("Query error", err);
      this.createToastr('danger', "Error querying objects", err.error);
    });
  }

  /** Shows a REST answer: in place of the results on screen, or after them (append, a further page). */
  private showQueryResult(queryResult: any, append: boolean): void {
    if (!append) {
      this.generalSharedBucketObjects = [];
      this.pilotSharedBucketObjects = [];
      this.userBucketObjects = [];
      this.extractedElements = [];
    }
    // new arrays: the parent gets a new list (and its @for sees the change)
    this.generalSharedBucketObjects = [...this.generalSharedBucketObjects];
    this.pilotSharedBucketObjects = [...this.pilotSharedBucketObjects];
    this.userBucketObjects = [...this.userBucketObjects];
    this.extractedElements = [...this.extractedElements];

    // Simple search (a GET) always came back as a bare array, which is
    // the only shape the loop below ever handled. Advanced search / Query
    // SQL (both POST /api/query) can come back wrapped - e.g. as
    // { results: [...] } - depending on the backend route. If that's the
    // actual cause of "results arrive but nothing renders" for those two
    // modes, this normalizes it instead of silently iterating zero items.
    const items = Array.isArray(queryResult)
      ? queryResult
      : (queryResult?.results || queryResult?.data || queryResult?.items || []);
    // a page ({ results, hasMore }); a bare array is everything (or a Query-Engine without pages)
    this.setHasMoreResults(!!this.resultsRequest && queryResult?.hasMore === true);

    if (!Array.isArray(queryResult) && !Array.isArray(queryResult?.results)) {
      console.warn("minioQuery(): response for mode", this.mode, "was not a bare array - unwrapped to", items.length, "item(s). Raw response:", queryResult);
    }

    let skipped = 0;
    for (let obj of items) {
      try {
        // Some responses may already be the record itself rather than
        // { record, name, element } - fall back to the item itself so a
        // shape difference between modes doesn't throw away the whole
        // batch (see the try/catch below either way).
        // `record` of a MinIO file (with bucketName) is the metadata of the file:
        // shown apart (the files list), not as data. Any other `record` (the
        // record of an API answer, of an Orion entity...) is data, shown with
        // the rest of the item.
        const fileMeta = QueryEngineComponent.isFileMetadata(obj.record) ? obj.record : undefined;
        const record = fileMeta || obj;
        // The item's own data, i.e. everything except the file metadata - taken
        // BEFORE the lines below add objectPath/pilot/insertedBy to obj.
        // Advanced search returns the stored Source documents as they are,
        // `{ _id, name, json | csv | <the file's own keys>, record }` for the
        // MinIO files: showing their `record` showed the metadata and never
        // the data itself.
        // `_collection`: the collection of an Advanced search result (shown as a label, not as data)
        const { _collection, ...ownData } = obj;
        if (fileMeta)
          delete ownData.record;
        // an unwrapped result (?unwrap=true): "../record" (or deeper) is the MinIO metadata of its document, like `record`
        const unwrapped = typeof obj.unWrappedFrom === 'string' ? QueryEngineComponent.unwrappedDocument(obj) : undefined;
        if (unwrapped && QueryEngineComponent.isFileMetadata(ownData[unwrapped.prefix + 'record']))
          delete ownData[unwrapped.prefix + 'record'];
        delete obj._collection;
        const collection = typeof _collection === 'string' ? this.beopenAPI.collectionLabel(_collection) : undefined;
        obj.objectPath = record.name;
        obj.pilot = record.bucketName;
        obj.insertedBy = record.insertedBy; //TODO now it is empty

        // TODO(technical debt, acknowledged - not something to silently
        // work around forever): BucketObjectsPush assumes every record is
        // a minio bucket object and, lacking a real `bucketName`, tries to
        // guess one by splitting `.name` on "/" and treating the first
        // segment as the bucket and the last as the file. For a plain
        // MongoDB document that isn't a bucket object at all, `.name` is
        // just ordinary text with no such structure - and this guess
        // doesn't fail safely on that: it can silently drop the record
        // (SMARTERA's "Italian", "English" - name has no "/", so bucket
        // and fileName both end up equal to the whole name and get
        // filtered out) or, worse, silently fabricate a bogus file entry
        // out of it (SMARTERA's "Bosnian/Croatian/Serbian" - that's a
        // language name, not a path, but its "/"s are enough to make
        // BucketObjectsPush invent bucket:"Bosnian" + file:"Serbian" and
        // show it as if it were a real file with no size or date). Both
        // are real, observed backend data, not edge cases. The real fix
        // is decoupling the query-result shape from Minio's file model on
        // both backend and frontend so results are represented
        // generically regardless of source; until then, only attempt this
        // classification when the record actually carries a real
        // `bucketName` - the one field BucketObjectsPush can't fall back
        // to guessing - so a record that isn't a bucket object never gets
        // put through a heuristic built for one. It still isn't lost: the
        // raw-record fallback below always keeps it available.
        if (record.bucketName) {
          this.BucketObjectsPush(record, this.isAdmin, this.generalSharedBucketObjects, this.pilotSharedBucketObjects, this.userBucketObjects, record.pilot);
        }

        if (obj.element !== undefined && obj.element !== null) {
          // Advanced search / Query SQL can extract a nested element out
          // of a matched file (obj.element is the JSON/GeoJSON sub-object
          // the query matched inside it) - more specific than the raw
          // record, so show that instead of it.
          const bucketName = record.bucketName || record.s3?.bucket?.name || "?";
          this.extractedElements.push({ name: bucketName + "/" + (obj.name || record.name || "?"), element: obj.element, collection });
        } else {
          // No nested element to be more specific than - show the item's
          // data. Simple search (isRawQuery: "yes" on the request) carries
          // the true unprocessed file in obj.raw: prefer that. Otherwise
          // show ownData - the item minus its `record` metadata (see where
          // it's taken, above). For items that have no `record` at all
          // (e.g. the SMARTERA language views, plain Mongo documents) that
          // is the whole item, same as before. `record` itself is only
          // shown when the item carries nothing else. It's the only place
          // some results (non-file Mongo documents) show up at all.
          // an extracted result (?extract): its value as it is, named after its document (onTopLevel) and the path
          const extracted = typeof obj.extractedFrom === 'string';
          const rawData = obj.raw !== undefined
            ? obj.raw
            : extracted ? ownData : (Object.keys(ownData).length ? ownData.json || ownData.csv || ownData : record);
          // an unwrapped result: named after its document and the array it comes from
          const name = extracted
            ? QueryEngineComponent.extractedName(obj)
            : unwrapped
            ? `${unwrapped.name} › ${obj.unWrappedFrom}`
            : record._id || obj.name || record.name || "?";
          this.extractedElements.push({ name, element: rawData, collection });
        }
      } catch (itemErr) {
        skipped++;
        console.error("minioQuery(): could not process one result item, skipping it - item was:", obj, itemErr);
      }
    }
    if (skipped > 0) {
      this.createToastr('warning', "Some results could not be displayed", `${skipped} of ${items.length} result(s) had an unexpected shape - see the console for details.`);
    }
    this.sendData();
  }

  /**
   * Shows the answer of an aggregation (see advancedRequest) in place of the results on screen: count, distinct values
   * and statistics as one card (a table: one row per value / group), the results of a pipeline one card each.
   */
  private showAggregateResult(result: any): void {
    // a sample: documents, shown as the documents are
    if (result?.type === 'sample') {
      this.setHasMoreResults(false);
      this.showQueryResult({ results: Array.isArray(result.results) ? result.results : [] }, false);
      return;
    }
    this.generalSharedBucketObjects = [];
    this.pilotSharedBucketObjects = [];
    this.userBucketObjects = [];
    this.setHasMoreResults(false);
    const label = (collection: string) => this.beopenAPI.collectionLabel(collection);
    const elements: any[] = [];
    switch (result?.type) {
      case 'count': {
        const perCollection = Object.entries(result.collections || {}).map(([collection, n]) => [label(collection), n]);
        elements.push({ name: this.tr('Aggregate result count'), element: { total: result.total, ...Object.fromEntries(perCollection) } });
        break;
      }
      case 'distinct':
        elements.push({ name: this.tr('Aggregate result distinct', { field: result.field, n: result.values?.length ?? 0 }), element: result.values || [] });
        break;
      case 'stats': {
        const by = Array.isArray(result.by) && result.by.length ? result.by.join(', ') : this.tr('Aggregate all documents');
        elements.push({ name: this.tr('Aggregate result stats', { by, n: result.groups?.length ?? 0 }), element: result.groups || [] });
        break;
      }
      case 'fields': {
        // one row per field: its path, how many documents have it, its types with their counts as text
        const rows = (Array.isArray(result.fields) ? result.fields : []).map((f: any) => ({
          path: f.path, count: f.count,
          types: Object.entries(f.types || {}).map(([type, n]) => `${type} ${n}`).join(', '),
        }));
        elements.push({ name: this.tr('Aggregate result fields', { n: rows.length, documents: result.documents ?? 0 }), element: rows });
        if (result.sampled)
          this.createToastr('warning', this.tr('Aggregate more title'), this.tr('Aggregate fields sampled'));
        break;
      }
      case 'pipeline':
        (Array.isArray(result.results) ? result.results : []).forEach((row: any, i: number) => {
          const isObject = row !== null && typeof row === 'object' && !Array.isArray(row);
          const { _collection, ...data } = isObject ? row : { value: row };
          const id = data._id === undefined ? `#${i + 1}` : typeof data._id === 'object' ? JSON.stringify(data._id) : String(data._id);
          elements.push({ name: id, element: data, collection: typeof _collection === 'string' ? label(_collection) : undefined });
        });
        break;
      default:
        console.warn("showAggregateResult(): not the answer of an aggregation:", result);
    }
    if (result?.hasMore)
      this.createToastr('warning', this.tr('Aggregate more title'), this.tr(result.type === 'pipeline' ? 'Aggregate more pipeline' : 'Aggregate more'));
    this.extractedElements = elements;
    this.sendData();
  }

  private setHasMoreResults(more: boolean): void {
    if (more !== this.hasMoreResults) {
      this.hasMoreResults = more;
      this.hasMoreResultsChange.emit(more);
    }
  }

  /**
   * A date of a "Date" filter (datetime-local: no time zone) as an ISO string (UTC); undefined if empty or invalid.
   * utc: the date typed is UTC; otherwise it is in the time zone of the browser.
   */
  static isoDate(value: any, utc = false): string | undefined {
    if (value === undefined || value === null || value === '') return undefined;
    const date = new Date(utc && typeof value === 'string' && !/(Z|[+-]\d{2}:?\d{2})$/i.test(value) ? value + 'Z' : value);
    return isNaN(date.getTime()) ? undefined : date.toISOString();
  }

  /** Advanced search filters as sent to the backend ("Find all" = no filters). */
  private buildMongoQuery(all: Boolean): any {
    let mongoQuery = {};
    if (!all)
      for (let l of this.lines) {
        if (l.type == "Date") {
          // only the bounds given (one is enough; none: no filter), as ISO strings (UTC): from included, to excluded
          // (from a midnight to the next one: exactly that day). l.utc: the dates typed are UTC, otherwise in the
          // time zone of the browser. The key is the path of the field (e.g. data.record.created_at), see the
          // Query-Engine services/dateFilter.js
          const range: Record<string, string> = {};
          const from = QueryEngineComponent.isoDate(l.from, l.utc), to = QueryEngineComponent.isoDate(l.to, l.utc);
          if (from) range['$gte'] = from;
          if (to) range['$lt'] = to;
          if (l.key && Object.keys(range).length) mongoQuery[l.key] = JSON.stringify(range);
        }
        // a key without a value: the documents that have the field (sent as text, as the dates: the Query-Engine
        // parses it, see bodyCheck)
        else if (l.type == "Exists") {
          if (l.key) mongoQuery[l.key] = JSON.stringify({ $exists: true });
        }
        // the other types: MongoDB read operators as text, as the Exists and Date ones (the Query-Engine allows them,
        // see its queryGuards); a filter without its value is left out
        else if (l.type == "Missing") {
          if (l.key) mongoQuery[l.key] = JSON.stringify({ $exists: false });
        }
        else if (l.type == "Number") {
          const range: Record<string, number> = {};
          const min = QueryEngineComponent.numberOf(l.min), max = QueryEngineComponent.numberOf(l.max);
          if (min !== undefined) range['$gte'] = min;
          if (max !== undefined) range['$lte'] = max;
          if (l.key && Object.keys(range).length) mongoQuery[l.key] = JSON.stringify(range);
        }
        else if (l.type == "One of") {
          const values = QueryEngineComponent.listOf(String(l.value ?? ''));
          if (l.key && values.length) mongoQuery[l.key] = JSON.stringify({ $in: values.flatMap(QueryEngineComponent.textAndNumber) });
        }
        else if (l.type == "Not equal") {
          const value = String(l.value ?? '');
          if (l.key) mongoQuery[l.key] = JSON.stringify(QueryEngineComponent.NUMBER_TEXT.test(value.trim()) ? { $nin: [value, Number(value)] } : { $ne: value });
        }
        else if (l.type == "Contains" || l.type == "Starts with") {
          const value = String(l.value ?? '');
          if (l.key && value) mongoQuery[l.key] = JSON.stringify({ $regex: (l.type == "Starts with" ? '^' : '') + QueryEngineComponent.escapeRegex(value), $options: 'i' });
        }
        // String: a line without a key or without a value is no filter (an empty line used to send { "": "" },
        // and a key alone { key: "" }: both found nothing). The documents with a field: Exists.
        else if (l.key && l.value !== undefined && l.value !== null && String(l.value) !== '') mongoQuery[l.key] = l.value;
      }
    return mongoQuery;
  }

  // ---- "Generate curl / fetch / axios" dialog

  openSnippet(): void {
    this.snippetFindAll = false;
    this.snippetCopied = false;
    this.refreshSnippet();
    this.snippetOpen = true;
    setTimeout(() => this.host.nativeElement.querySelector<HTMLElement>('.ds-modal')?.focus());
  }

  closeSnippet(): void {
    this.snippetOpen = false;
  }

  @HostListener('document:keydown.escape')
  onEscape(): void {
    if (this.snippetOpen) this.closeSnippet();
  }

  setSnippetLang(lang: SnippetLang): void {
    this.snippetLang = lang;
    this.refreshSnippet();
  }

  refreshSnippet(): void {
    this.snippetCopied = false;
    const request = this.currentRequest();
    this.snippetCode = request ? toSnippet(this.snippetLang, request, this.snippetAuthHeader()) : '';
  }

  /** The request "Apply Query" (or "Find all", see snippetFindAll) would send right now. */
  private currentRequest(): QueryRequest | undefined {
    if (this.mode === "Query GraphQL")
      return this.beopenAPI.buildGraphqlRequest(this.graphqlText, this.visibility);
    const all = (this.mode === "Advanced search" || this.mode === "Simple search") && this.snippetFindAll;
    // an incomplete aggregation in the form: the request without it
    const advanced = this.advancedRequest.options;
    const page = this.mode === "Advanced search" && !advanced?.aggregate ? { limit: this.beopenAPI.advancedSearchPageSize(), skip: 0 } : undefined;
    return this.beopenAPI.buildQueryRequest(this.mode, this.searchValue(all), this.buildMongoQuery(all), this.sqlQuery, this.visibility, this.type, page, this.collectionsFor(), this.unwrapOptions, advanced);
  }

  /** Simple search text: none for "Find all" (the backend then returns everything the user may see). */
  private searchValue(all: Boolean): string {
    return all && this.mode === "Simple search" ? "" : this.value;
  }

  // ---- GraphQL example queries, built from the data the user can see (see graphql-examples.ts)

  // undefined until loaded: the editor keeps its hardcoded fallback examples
  graphqlExamples?: GqlExample[];
  fallbackGqlExamples = FALLBACK_GQL_EXAMPLES;
  // from assets/query-examples.json: the SQL examples (replacing the built-in ones), GraphQL ones added at the end
  sqlExamples: SqlExample[] = DEFAULT_SQL_EXAMPLES;
  private extraGqlExamples: GqlExample[] = [];

  private async loadQueryExamples(): Promise<void> {
    const file = await this.beopenAPI.getQueryExamples();
    if (file.sql) this.sqlExamples = file.sql;
    if (file.graphql?.length) {
      this.extraGqlExamples = file.graphql;
      this.fallbackGqlExamples = [...FALLBACK_GQL_EXAMPLES, ...file.graphql];
      if (this.graphqlExamples) this.graphqlExamples = [...this.graphqlExamples, ...file.graphql];
    }
  }
  private graphqlExamplesByVisibility = new Map<string, Promise<GqlExample[]>>();

  async loadGraphqlExamples(): Promise<void> {
    const key = this.visibility ?? "";
    let examples = this.graphqlExamplesByVisibility.get(key);
    if (!examples) {
      examples = this.fetchGraphqlExamples();
      this.graphqlExamplesByVisibility.set(key, examples);
    }
    const built = await examples;
    if ((this.visibility ?? "") === key) // not changed in the meantime
      this.graphqlExamples = [...built, ...this.extraGqlExamples];
  }

  private async fetchGraphqlExamples(): Promise<GqlExample[]> {
    // null = couldn't be read (unreachable, older backend without the field...): fallback examples for that part
    const read = async (query: string) => {
      try {
        return (await firstValueFrom(this.beopenAPI.graphqlQuery(query, this.visibility)))?.data ?? null;
      } catch {
        return null;
      }
    };
    const [sources, surveys] = await Promise.all([read(SOURCES_DISCOVERY_QUERY), read(SURVEYS_DISCOVERY_QUERY)]);
    return buildGqlExamples({
      sources: sources ? { sample: sources.sample?.[0], api: sources.api?.[0] } : null,
      surveys: Array.isArray(surveys?.surveys) ? surveys.surveys : null,
    });
  }

  ngOnChanges(changes: SimpleChanges): void {
    // other visibility, other visible data
    if (changes['visibility'] && !changes['visibility'].firstChange && this.mode === "Query GraphQL")
      this.loadGraphqlExamples();
  }

  private snippetAuthHeader(): string | null {
    if (!this.authEnabled) return null;
    const token = this.snippetIncludeToken ? this.currentAccessToken() : null;
    return `Bearer ${token || '<TOKEN>'}`;
  }

  // The access token now (AuthService reads it from the storage of the login, without waiting).
  private currentAccessToken(): string | null {
    return this.auth.accessTokenNow();
  }

  // In the component, not the template: "<TOKEN>" inside {{ }} is read as an HTML tag by the template parser.
  get snippetTokenNote(): string {
    return this.snippetIncludeToken
      ? 'This code contains your access token: do not share it.'
      : 'Replace <TOKEN> with a valid access token.';
  }

  get snippetFileName(): string {
    const lang = this.snippetLangs.find(l => l.id === this.snippetLang);
    return `query-engine-request.${lang?.extension || 'txt'}`;
  }

  async copySnippet(): Promise<void> {
    try {
      await navigator.clipboard.writeText(this.snippetCode);
    } catch {
      // No navigator.clipboard outside secure contexts (plain http): old execCommand way.
      const ta = document.createElement('textarea');
      ta.value = this.snippetCode;
      ta.setAttribute('readonly', '');
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.select();
      document.execCommand('copy');
      ta.remove();
    }
    this.snippetCopied = true;
    clearTimeout(this.snippetCopiedTimer);
    this.snippetCopiedTimer = setTimeout(() => this.snippetCopied = false, 1600);
  }

  downloadSnippet(): void {
    const url = URL.createObjectURL(new Blob([this.snippetCode], { type: 'text/plain' }));
    const a = document.createElement('a');
    a.href = url;
    a.download = this.snippetFileName;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url));
  }

  runGraphqlQuery(kind: 'query' | 'all' = 'query'): void {
    if (this.graphqlBlocked || this.loading) {
      return;
    }
    if (!this.graphqlText.trim()) {
      this.createToastr('warning', "Empty query", "GraphQL empty query");
      return;
    }
    this.pendingQuery = this.track(kind, this.beopenAPI.graphqlQuery(this.graphqlText, this.visibility)).subscribe({
      next: res => this.showGraphqlResult(res),
      error: err => {
        // Apollo answers syntax/validation errors (unknown field, wrong
        // argument type, ...) with HTTP 400 and the usual { errors: [...] }
        // body - the same shape as a 200 with errors, so show them the same way.
        if (Array.isArray(err?.error?.errors)) {
          this.showGraphqlResult(err.error);
        } else {
          console.error("GraphQL query error", err);
          this.createToastr('danger', "Error querying objects", err?.message || "GraphQL request failed");
        }
      },
    });
  }

  /**
   * GraphQL results don't have the { record, element } shape the REST modes
   * return, and aren't bucket files: every top-level field of `data` becomes
   * one or more entries in the "Matched elements" list (one per item when the
   * field is a list), shown as-is. `data` and `errors` can both be present -
   * GraphQL returns partial results - so both are shown.
   */
  private showGraphqlResult(res: any): void {
    this.resultsRequest = undefined;
    this.setHasMoreResults(false);
    this.generalSharedBucketObjects = [];
    this.pilotSharedBucketObjects = [];
    this.userBucketObjects = [];
    this.extractedElements = [];

    const data = res?.data && typeof res.data === "object" ? res.data : {};
    for (const [field, val] of Object.entries<any>(data)) {
      if (Array.isArray(val)) {
        val.forEach((item, i) => this.extractedElements.push({
          name: `${field}[${i}]` + (item?._id ? ` · ${item._id}` : ""),
          element: item,
        }));
      } else if (val !== null && val !== undefined) {
        this.extractedElements.push({ name: field, element: val });
      }
    }

    const errors: any[] = Array.isArray(res?.errors) ? res.errors : [];
    if (errors.length) {
      const shown = errors.slice(0, 3).map(e => e?.message || String(e)).join(" — ");
      const more = errors.length > 3 ? ` (+${errors.length - 3})` : "";
      this.createToastr('danger', "GraphQL query returned errors", shown + more);
    } else if (!this.extractedElements.length) {
      this.createToastr('info', "No results", "GraphQL no results");
    }
    this.sendData();
  }

  /**
   * Wraps a query request so the loading state follows it: set when it's
   * subscribed, cleared by finalize() whatever happens next - answer, error,
   * or cancelQuery() unsubscribing (which also aborts the HTTP request).
   * Callers keep the subscription in pendingQuery so cancelQuery() can reach it.
   */
  private track<T>(kind: 'query' | 'all' | 'more', request: Observable<T>): Observable<T> {
    return defer(() => {
      this.startLoading(kind);
      return request;
    }).pipe(finalize(() => this.stopLoading()));
  }

  cancelQuery(): void {
    if (!this.pendingQuery) {
      return;
    }
    this.pendingQuery.unsubscribe();
    this.createToastr('info', "Query cancelled", "Query cancelled");
  }

  private startLoading(kind: 'query' | 'all' | 'more'): void {
    this.loading = kind;
    this.loadingSeconds = 0;
    clearInterval(this.loadingTimer);
    this.loadingTimer = setInterval(() => this.loadingSeconds++, 1000);
    if (kind !== 'more') this.loadingChange.emit(true);
  }

  private stopLoading(): void {
    clearInterval(this.loadingTimer);
    this.loadingTimer = undefined;
    this.pendingQuery = undefined;
    if (this.loading) {
      const more = this.loading === 'more';
      this.loading = null;
      if (!more) this.loadingChange.emit(false);
    }
  }

  ngAfterViewInit(): void {
    if (typeof IntersectionObserver === 'undefined') {
      return;
    }
    // One element observed, but a batch can hold several entries for it
    // (e.g. the layout settling during load): only the last one is current.
    this.stuckObserver = new IntersectionObserver(entries => {
      const entry = entries[entries.length - 1];
      const stuck = !entry.isIntersecting && entry.boundingClientRect.top > (entry.rootBounds?.bottom ?? window.innerHeight);
      if (stuck !== this.actionsStuck) {
        this.zone.run(() => {
          this.actionsStuck = stuck;
          this.actionsStuckChange.emit(stuck);
        });
      }
      // -14px: the row's `bottom` offset (see .ds-action-row in the scss).
    }, { rootMargin: '0px 0px -14px 0px' });
    this.stuckObserver.observe(this.panelEnd.nativeElement);
  }

  /**
   * The notices of config.json for the mode on screen ("notices.simpleSearch", "advancedSearch", "sqlQuery",
   * "graphqlQuery"): shown in yellow after the notices the mode already has (services/notices.service.ts).
   */
  get modeNotices(): SiteNotice[] {
    const section = MODE_NOTICES[this.mode];
    if (!section) return [];
    this.noticesService ??= new NoticesService(this.configService, this.translation);
    return this.noticesService.notices(section);
  }
  private noticesService?: NoticesService;

  /**
   * Limits to show under the Simple search field. API / Orion records are public data, searched only with the
   * Public visibility (or with authentication disabled): their limits don't apply to Private / Shared searches.
   */
  get shownSimpleSearchLimits(): QueryWarning[] {
    const liveSourcesSearched = !this.authEnabled || this.visibility === "public";
    // hidden only for the collections the user left out: a collection the Simple search can't search (its pill is
    // disabled) keeps its warning - it says why. A warning without collection (an older Query-Engine): always shown.
    const leftOut = (id: string) => this.collectionOptions.some(c => c.id === id && this.collectionAvailable(c, 'Simple search')) && !this.isCollectionSelected(id);
    return this.simpleSearchLimits
      .filter(w => w.code === "MINIO_DISABLED" || liveSourcesSearched)
      .filter(w => !w.collection || !leftOut(w.collection));
  }

  /**
   * Translated text of a warning ("Simple search warning <CODE>", with {{source}} and {{collection}}: the label of
   * its collection, e.g. Datapoints), else the backend's message.
   */
  warningText(w: QueryWarning): string {
    const key = `Simple search warning ${w.code}`;
    const id = w.collection ?? QueryEngineComponent.WARNING_COLLECTION[w.code];
    const text = this.tr(key, { source: w.source ?? "", collection: id ? this.beopenAPI.collectionLabel(id) : "" });
    return text && text !== key ? text : w.message;
  }
  // the collection of the warnings of an older Query-Engine (no `collection`)
  private static readonly WARNING_COLLECTION: Record<string, string> = { MINIO_DISABLED: "minio", API_DISABLED: "api", ORION_DISABLED: "orion" };

  private tr(key: string, params?: object): string {
    try {
      return this.translation?.instant?.(key, params) ?? key;
    } catch {
      return key;
    }
  }

  ngOnDestroy(): void {
    this.queryWarningsSub?.unsubscribe();
    this.authenticatedSub?.unsubscribe();
    clearTimeout(this.snippetCopiedTimer);
    this.pendingQuery?.unsubscribe();
    clearInterval(this.loadingTimer);
    this.stuckObserver?.disconnect();
  }

  BucketObjectsPush = this.dataSpaceService.BucketObjectsPush.bind(this.dataSpaceService);

  line(add) {
    if (add === 1) this.lines.push({ key: "", value: "" });
    else this.lines.pop();
  }

  createToastr(
    status: ToastStatus,
    message: string,
    description: string
  ) {
    try {
      return this.translation.get(description).subscribe((res: string) => {
        this.toastService.show(status, message, res, 15000);
      });
    } catch (error) {
      console.error(error);
      this.toastService.show(status, message, description, 15000);
    }
  }

  onKeysChange(data: any[], i) {
    this.lines[i].key = data;
  }

  valueVerifiedChange(data: any[], i) {
    this.valueVerified[i] = data;
  }

  keyVerifiedChange(data: any[], i) {
    this.keyVerified[i] = data;
  }

  onValuesChange(data: any[], i) {
    this.lines[i].value = data;
  }

  sendData() {
    this.extractedElementsChange.emit(this.extractedElements);
    this.generalSharedBucketObjectsChange.emit(this.generalSharedBucketObjects);
    this.pilotSharedBucketObjectsChange.emit(this.pilotSharedBucketObjects);
    this.userBucketObjectsChange.emit(this.userBucketObjects);
  }
}
