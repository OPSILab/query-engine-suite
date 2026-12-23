import { HttpClient, HttpHeaders, HttpParams } from "@angular/common/http";
import { Injectable } from "@angular/core";
import { ConfigService } from "./config.service";
import { Observable, Subject, firstValueFrom, map } from "rxjs";
import { BeopenUser } from "../model/beopen-user";
import { QueryRequest } from "../data-space/query-engine/request-snippets";

// Trimmed copy of the dashboard's BeopenAPIService: only the calls used by
// the query engine (Simple search / Advanced search / Query SQL) are kept.
// See the main dashboard's src/app/pages/services/be-open.service.ts for the
// full API surface (dataset management, file upload, superset, ...).
/** Drops headers without a value (e.g. visibility not chosen yet) instead of sending "undefined". */
export function definedHeaders(headers: Record<string, any>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const key in headers)
    if (headers[key] !== undefined && headers[key] !== null) out[key] = String(headers[key]);
  return out;
}

/**
 * What a query did not search or returned incomplete, as sent by the Query-Engine (Simple search): in the
 * X-Query-Warnings header of a query, or from /api/query/simple/limits. "config": left out by the configuration
 * (e.g. Orion disabled); "runtime": happened during this query (an API unreachable, results truncated...).
 */
export interface QueryWarning {
  kind: "config" | "runtime";
  code: string;
  source?: string;
  /** The collection the warning is about (minio / api / orion), when it is about one. */
  collection?: string;
  message: string;
}

/** Default page size of the keys / values / entries suggestions: config.json "suggestionsPageSize" overrides it. */
export const SUGGESTIONS_PAGE_SIZE = 100;

/**
 * Default page size of the Advanced search results: config.json "advancedSearchPageSize" overrides it (see
 * BeopenAPIService.advancedSearchPageSize). Never above the Query-Engine's queryOptions.advancedSearchMaxResults.
 */
export const ADVANCED_SEARCH_PAGE_SIZE = 50;

/**
 * A page of results: { limit, skip } in the request, { results, hasMore, next } in the response. The limit applies
 * to each collection; skip is a number (every collection) or the `next` of the previous page ({ <collection>: n }).
 */
/**
 * Advanced search: the arrays of the results unwrapped by the Query-Engine (?unwrap=true): one result per element,
 * with unWrappedFrom (the array) and the other fields of the document as "../<field>". onlyArrayOfObjects
 * (?unwrapOnlyArrayOfObjects=true): only the arrays of objects, the arrays of values stay fields.
 * fields (?select / ?extract / ?narrow, with or without unwrap): the fields of the results, see ResultFields.
 */
export interface UnwrapOptions {
  unwrap: boolean;
  onlyArrayOfObjects?: boolean;
  /**
   * ?unwrapPath: another level than the top of the documents, a dotted path of fields: an object (its arrays) or an
   * array (only that one). The context is relative: "../" the object holding the arrays, "../../" the one above...
   */
  path?: string;
  /** The fields of the results (Query-Engine services/extract.js), sent with unwrap off too (unwrap: false). */
  fields?: ResultFields;
}

/**
 * Advanced search: the fields of the results, dotted paths (b.c), after unwrap (the paths of the unwrapped results).
 * Of { a: 1, b: { c: [1, 2, 3], d: 3 } } with b.c:
 *  - select (?select=b.c,b.e): only those fields, with their structure: { b: { c: [1, 2, 3] } } (and _id)
 *  - extract (?extract=b.c, one path): the value - { value: [1, 2, 3] }, or the fields of an object -, with
 *    extractedFrom (the path) and onTopLevel (the important fields of the document: source, datePolled...)
 *  - narrow (?narrow=b.c,b.e): only the selected fields at their level: { a: 1, b: { c: [1, 2, 3] } }
 */
export type ResultFieldsMode = 'select' | 'extract' | 'narrow';
export interface ResultFields {
  mode: ResultFieldsMode;
  paths: string[];
}

/**
 * Advanced search: what to have instead of the list of documents (Query-Engine services/aggregate.js, body.aggregate):
 *  - count: { type, total, collections: { <collection>: n } }
 *  - distinct: the values of a field with how many times each one is there: { type, field, values: [{ value, count }], hasMore }
 *  - stats: the documents grouped by fields, with their count and sum / avg / min / max of fields:
 *    { type, by, measures, groups: [{ <field>: ..., count, "avg(value)": ... }], hasMore }
 *  - fields: the fields of the documents found, with how many documents have each one and their types:
 *    { type, documents, sampled, fields: [{ path, count, types: { string: 12 } }], hasMore }
 *  - sample: documents found at random: { type, results: [...] }
 *  - pipeline: an aggregation pipeline of MongoDB after the search (only if the Query-Engine allows it):
 *    { type, results: [...], hasMore }
 * Not with page, unwrap, the fields of the results or sort (they are for the list of documents).
 */
export type AggregateType = 'count' | 'distinct' | 'stats' | 'fields' | 'sample' | 'pipeline';
export type AggregateOp = 'sum' | 'avg' | 'min' | 'max' | 'stdDev' | 'distinct';
export type Aggregation =
  | { type: 'count' }
  | { type: 'distinct'; field: string; sort?: 'count' | 'value'; limit?: number }
  | { type: 'stats'; by: string[]; measures: { op: AggregateOp; field: string }[]; sort?: { by: string; order: 'asc' | 'desc' }; limit?: number; timezone?: string }
  | { type: 'fields'; documents?: number; limit?: number }
  | { type: 'sample'; size?: number }
  | { type: 'pipeline'; stages: any[] };

/** Advanced search sort of the documents (body.sort): at most 3 fields, then _id. */
export interface SortField {
  field: string;
  order: 'asc' | 'desc';
}

/**
 * Advanced search options of the body besides the filters: sort of the documents, or an aggregation instead; match
 * "any": at least one filter (default: all of them); sameElement: the filters on <path>.<...> on the same element of
 * the array at that path.
 */
export interface AdvancedOptions {
  sort?: SortField[];
  aggregate?: Aggregation;
  match?: 'any';
  sameElement?: string;
}

export interface ResultsPage {
  limit: number;
  skip: number | Record<string, number>;
  /**
   * With unwrap the limit counts the unwrapped results, and a document can be cut between two pages: the rows of
   * its first document already shown, per collection (the answer's `nextRows`).
   */
  skipRows?: Record<string, number>;
}

/**
 * The collections of the Query-Engine (one per Source-Connector connector): api (apiConnector records), orion
 * (Orion datasets, datapoints), minio (MinIO files), and the others its config declares (e.g. sql, the rows of
 * external databases). advancedSearch / simpleSearch: searched by that mode.
 */
export interface CollectionInfo {
  id: string;
  advancedSearch: boolean;
  simpleSearch: boolean;
  /** Selected for a user who has not chosen yet (the Query-Engine's queryOptions.defaultCollections). */
  default?: boolean;
  /** Copied to PostgreSQL (collections.<id>.toPostgres): found by the SQL queries. undefined: an older Query-Engine. */
  sql?: boolean;
}

/** GET /api/ai/info: the AI search of the Query-Engine (no secrets). */
export interface AiInfo {
  enabled: boolean;
  /** The model the server offers (its key is never sent here). */
  server: { provider: string; model: string } | null;
  /** The user may bring its own provider, model and key. */
  personalKeys: boolean;
  /** The providers offered for an own key. */
  providers: string[];
}

/** The model of the user: provider (one of AiInfo.providers), model and key. The key stays in the memory of the page. */
export interface AiOwnModel {
  provider: string;
  model: string;
  apiKey: string;
}

export interface AiMessage {
  role: 'user' | 'assistant';
  content: string;
}

/**
 * A search proposed by the LLM, checked by the Query-Engine. advanced: `search` is a ready search of config.json
 * (presetSearches: label, filters, fields, result, match, sameElement, collections).
 */
export type AiQuery =
  | { mode: 'advanced'; search: any }
  | { mode: 'simple'; text: string; collections?: string[] }
  | { mode: 'sql'; sql: string }
  | { mode: 'graphql'; query: string };

export interface AiAnswer {
  reply: string;
  query: AiQuery | null;
  /** A field of the proposal that no collection has: probably invented. */
  warnings: { code: string; field?: string }[];
  /** What the Query-Engine left out of the proposal, and why. */
  dropped: string[];
  /** provider: model, when it is the one of the server. */
  model?: string;
}

/**
 * assets/query-examples.json (optional, can be mounted with a volume): "sql" replaces the built-in SQL examples,
 * "graphql" is added after the GraphQL examples built from the data. A query is a string or a list of lines.
 */
export interface QueryExamples {
  sql?: { label: string; sql: string }[];
  graphql?: { label: string; query: string }[];
}

/** Names shown for the collections, unless config.json has "collectionLabels". */
export const DEFAULT_COLLECTION_LABELS: Record<string, string> = { api: "Sources", orion: "Datapoints", minio: "MinIO", sql: "Databases", cassandra: "Cassandra", redis: "Redis", mongodb: "MongoDB", elasticsearch: "Elasticsearch", kafka: "Kafka" };

/**
 * An HTTP request of the Source-Connector, failed or successful (its statuslog collection, GET /api/statuslog of the
 * Query-Engine).
 * body / data: text (JSON for objects), cut at the Source-Connector's statusLog.maxDataSize (bodyTruncated /
 * dataTruncated, with the original length). headers: values "<masked>" unless the user is an administrator; saved as
 * JSON text when MongoDB refused their field names.
 */
export interface StatusLogRecord {
  _id?: string;
  createdAt: string;
  /** The configured API (apiConnectorConfig.apiUrls) the request belongs to, if any. */
  api?: string;
  host?: string;
  method?: string;
  url?: string;
  fullUrl?: string;
  params?: any;
  headers?: Record<string, any> | string;
  body?: string;
  bodyTruncated?: boolean;
  bodyLength?: number;
  status?: number;
  statusText?: string;
  data?: string;
  dataTruncated?: boolean;
  dataLength?: number;
  /** No answer (timeout, connection refused...): the message and code of the error. */
  error?: string;
  code?: string;
  /** "success" / "error" (records saved before the successes were logged have none: errors). */
  outcome?: StatusLogOutcome;
  /** From the request to its answer (or error), in milliseconds. */
  durationMs?: number;
  /** When MongoDB deletes it (the successes, statusLog.successRetentionDays of the Source-Connector). */
  expiresAt?: string;
  /** Its url is ignored (listed only because of a url filter). */
  ignored?: boolean;
  /** Ignored because its url begins with this prefix (not as an exact url). */
  ignoredPrefix?: string;
}

export type StatusLogIgnoreMatch = 'exact' | 'prefix';

/** An url (or a prefix: the urls that begin with it) whose requests the status log leaves out unless filtered by url. */
export interface StatusLogIgnoredUrl {
  url: string;
  /** "prefix": every url that begins with `url`; none: that url only. */
  match?: 'prefix';
  createdAt?: string;
  /** Who ignored it ("<masked>" for non administrators). */
  by?: string;
  /** In the Query-Engine config (statusLog.ignoredUrls / ignoredPrefixes): not restored from here. */
  fromConfig?: boolean;
}

export interface StatusLogPage {
  items: StatusLogRecord[];
  /** Every record matching the filters. */
  total: number;
  /** The header values are hidden (not an administrator, or authentication disabled). */
  masked: boolean;
  /** Ignored urls left out of the answer (0 with a url filter). */
  ignoredExcluded: number;
}

/** Filters of the status log: from / to (ISO dates, createdAt), part of the url. */
export type StatusLogOutcome = 'error' | 'success';

export interface StatusLogFilters {
  from?: string;
  to?: string;
  url?: string;
  /** Only the failed / successful requests (none: all). */
  outcome?: StatusLogOutcome;
}

export interface SuggestionsPage<T> {
  items: T[];
  /** More pages after this one. */
  hasMore: boolean;
}

export interface SuggestionEntry {
  key: string;
  value: string;
}

/** X-Query-Warnings: URI-encoded JSON array. Anything unreadable counts as no warning. */
export function parseQueryWarnings(header: string | null | undefined): QueryWarning[] {
  if (!header) return [];
  try {
    const warnings = JSON.parse(decodeURIComponent(header));
    return Array.isArray(warnings) ? warnings.filter(w => w && typeof w.code === "string") : [];
  } catch {
    return [];
  }
}

@Injectable({
  providedIn: "root",
})
export class BeopenAPIService {
  /** Warnings sent with the response of a query (see QueryWarning). */
  readonly queryWarnings$ = new Subject<QueryWarning[]>();

  /**
   * config.json "userInfoBaseUrl": the base url of the user API (GET {userInfoBaseUrl}/api/user, e.g. the BeOpen
   * dashboard); "beopenApiBaseUrl", its old name, is read too (the configurations of the BeOpen project). Empty: no
   * such API, the user is read from the token.
   */
  readonly userInfoBaseUrl: string;
  queryEngineBaseUrl: string;
  /**
   * Apollo's endpoint on the Query-Engine. Mounted at the app root
   * (applyMiddleware({ path: '/graphql' }) in Query-Engine/index.js), not
   * under the REST basePath, hence not "/api/graphql". Overridable with an
   * optional "graphqlUrl" in config.json, for deployments where a reverse
   * proxy exposes it somewhere else.
   */
  graphqlEndpoint: string;
  /**
   * Highest page sizes the Query-Engine accepts (GET /api/collections "limits": its advancedSearchMaxResults and
   * suggestionsMaxResults). Unknown until getCollections() answers, or with an older Query-Engine: then not capped.
   */
  queryEngineLimits: { advancedSearch?: number; suggestions?: number } = {};
  /**
   * The aggregations the Query-Engine offers to the Advanced search (GET /api/collections "aggregations": count,
   * distinct, stats, and pipeline if allowed). [] until getCollections() answers, or with an older Query-Engine (no
   * aggregations and no sort: the frontend offers neither).
   */
  aggregationTypes: AggregateType[] = [];

  constructor(private http: HttpClient, private configService: ConfigService) {
    this.userInfoBaseUrl = this.configService.getSettings("userInfoBaseUrl", "") ||
      this.configService.getSettings("beopenApiBaseUrl", "");
    // beopenApiBaseUrl, the old name, also as the Query-Engine when queryEngineBaseUrl is missing (BeOpen project)
    this.queryEngineBaseUrl =
      this.configService.getSettings().queryEngineBaseUrl ||
      this.configService.getSettings().beopenApiBaseUrl;
    this.graphqlEndpoint =
      this.configService.getSettings("graphqlUrl", null) ||
      `${this.queryEngineBaseUrl}/graphql`;
  }

  /**
   * Sends a GraphQL document as-is, with the `visibility` header: with authentication
   * on, the resolvers scope the results like the REST modes (Private/Shared/Public).
   */
  public graphqlQuery(query: string, visibility?: string): Observable<any> {
    return this.send(this.buildGraphqlRequest(query, visibility));
  }

  public buildGraphqlRequest(query: string, visibility?: string): QueryRequest {
    return { method: "POST", url: this.graphqlEndpoint, params: {}, headers: { visibility }, body: { query } };
  }

  public getUser(): Observable<BeopenUser> {
    return this.http.get<BeopenUser>(`${this.userInfoBaseUrl}/api/user`);
  }

  public minioQuery(
    mode: string,
    value,
    mongoQuery,
    sqlQuery: string,
    visibility: string,
    type: string,
    page?: ResultsPage,
    collections?: string[],
    unwrap?: UnwrapOptions,
    advanced?: AdvancedOptions
  ): Observable<any> {
    const request = this.buildQueryRequest(mode, value, mongoQuery, sqlQuery, visibility, type, page, collections, unwrap, advanced);
    return request ? this.send(request) : undefined;
  }

  /**
   * The request each REST mode sends, as plain data: minioQuery() sends it and the
   * "Generate curl / fetch / axios" dialog turns it into code, so the two always match.
   * Advanced search with a page: the response is { results, hasMore, skip, limit, next } instead of the list.
   * collections: the collections searched by Advanced / Simple search (undefined: all of them).
   * unwrap: Advanced search only, options in the query string. The filters go in the body only (mongoQuery): the
   * Query-Engine reads them there (it also merges those of the query string, for older clients); the query string
   * carries the file type (format) and the unwrap / fields options, which it reads only there.
   * advanced: Advanced search only, in the body: the sort of the documents, or an aggregation instead of them (then
   * without page, unwrap and fields).
   */
  public buildQueryRequest(
    mode: string,
    value,
    mongoQuery,
    sqlQuery: string,
    visibility: string,
    type: string,
    page?: ResultsPage,
    collections?: string[],
    unwrap?: UnwrapOptions,
    advanced?: AdvancedOptions
  ): QueryRequest | undefined {
    const url = `${this.queryEngineBaseUrl}/api/query`;
    switch (mode) {
      case "Advanced search": {
        const params: Record<string, string> = {};
        if (type !== undefined && type !== null) params["format"] = String(type);
        if (unwrap?.unwrap) {
          params["unwrap"] = "true";
          if (unwrap.onlyArrayOfObjects) params["unwrapOnlyArrayOfObjects"] = "true";
          if (unwrap.path) params["unwrapPath"] = unwrap.path;
        }
        if (unwrap?.fields?.paths.length) params[unwrap.fields.mode] = unwrap.fields.paths.join(",");
        const extra = {
          ...(advanced?.aggregate ? { aggregate: advanced.aggregate } : advanced?.sort?.length ? { sort: advanced.sort } : {}),
          ...(advanced?.match ? { match: advanced.match } : {}),
          ...(advanced?.sameElement ? { sameElement: advanced.sameElement } : {}),
        };
        return { method: "POST", url, params, headers: { visibility }, body: { mongoQuery, ...(page ? { page } : {}), ...(collections ? { collections } : {}), ...extra } };
      }
      case "Query SQL":
        return { method: "POST", url, params: {}, headers: { visibility }, body: { query: sqlQuery } };
      case "Simple search":
        return { method: "GET", url, params: { value: String(value ?? ""), ...(collections ? { collections: collections.join(",") } : {}) }, headers: { visibility, isRawQuery: "yes" } };
    }
  }

  private send(request: QueryRequest): Observable<any> {
    return this.http.request<any>(request.method, request.url, {
      body: request.body,
      params: new HttpParams({ fromObject: request.params }),
      headers: new HttpHeaders(definedHeaders(request.headers)),
      observe: "response",
    }).pipe(map(response => {
      const warnings = parseQueryWarnings(response.headers?.get("X-Query-Warnings"));
      if (warnings.length) this.queryWarnings$.next(warnings);
      return response.body;
    }));
  }

  /** What the configuration leaves out of the Simple search ([] with a Query-Engine that doesn't report it). */
  /** A page of the requests of the Source-Connector, newest first (empty filters left out). */
  getStatusLog(filters: StatusLogFilters, page: { limit: number; skip: number }): Promise<StatusLogPage> {
    const params: Record<string, string> = { limit: String(page.limit), skip: String(page.skip) };
    for (const key of ['from', 'to', 'url', 'outcome'] as const)
      if (filters[key]) params[key] = filters[key]!;
    return firstValueFrom(this.http.get<StatusLogPage>(`${this.queryEngineBaseUrl}/api/statuslog`, { params }))
      .then(res => ({
        items: Array.isArray(res?.items) ? res.items : [],
        total: Number.isInteger(res?.total) ? res.total : 0,
        masked: res?.masked !== false,
        ignoredExcluded: Number.isInteger(res?.ignoredExcluded) ? res.ignoredExcluded : 0,
      }));
  }

  /** The ignored urls of the status log. */
  getStatusLogIgnored(): Promise<StatusLogIgnoredUrl[]> {
    return firstValueFrom(this.http.get<{ urls: StatusLogIgnoredUrl[] }>(`${this.queryEngineBaseUrl}/api/statuslog/ignored`))
      .then(res => (Array.isArray(res?.urls) ? res.urls : []));
  }

  /** Ignores the requests of `url` (match "prefix": of every url that begins with it) (administrators only); the
   *  ignored urls after the change. */
  ignoreStatusLogUrl(url: string, match: StatusLogIgnoreMatch = 'exact'): Promise<StatusLogIgnoredUrl[]> {
    const body = match === 'prefix' ? { url, match } : { url };
    return firstValueFrom(this.http.post<{ urls: StatusLogIgnoredUrl[] }>(`${this.queryEngineBaseUrl}/api/statuslog/ignored`, body))
      .then(res => (Array.isArray(res?.urls) ? res.urls : []));
  }

  /** Lists the requests of `url` (or of the prefix) again (administrators only); the ignored urls after the change. */
  restoreStatusLogUrl(url: string, match: StatusLogIgnoreMatch = 'exact'): Promise<StatusLogIgnoredUrl[]> {
    const params: Record<string, string> = match === 'prefix' ? { url, match } : { url };
    return firstValueFrom(this.http.delete<{ urls: StatusLogIgnoredUrl[] }>(`${this.queryEngineBaseUrl}/api/statuslog/ignored`, { params }))
      .then(res => (Array.isArray(res?.urls) ? res.urls : []));
  }

  getSimpleSearchLimits(): Promise<QueryWarning[]> {
    return firstValueFrom(this.http.get<{ warnings: QueryWarning[] }>(`${this.queryEngineBaseUrl}/api/query/simple/limits`))
      .then(res => (Array.isArray(res?.warnings) ? res.warnings : []))
      .catch(() => []);
  }


  // ---- keys / values / entries suggestions, one page at a time (the Query-Engine never reads them all)

  // collections: only the suggestions of those collections (undefined: all of them)
  // format: only those of an Advanced search file type - JSON, CSV, GeoJSON, or "object" (no file type: top-level
  // fields); undefined: all of them. An older Query-Engine ignores it.

  /** Keys starting with `prefix` (case insensitive), sorted. */
  getKeys(prefix = "", skip = 0, limit = this.suggestionsPageSize(), collections?: string[], format?: string): Promise<SuggestionsPage<string>> {
    return this.suggestionsPage("keys", { key: prefix }, skip, limit, (row: any) => row?.key, collections, format);
  }

  /** Values starting with `prefix` (case insensitive), sorted. */
  getValues(prefix = "", skip = 0, limit = this.suggestionsPageSize(), collections?: string[], format?: string): Promise<SuggestionsPage<string>> {
    return this.suggestionsPage("values", { value: prefix }, skip, limit, (row: any) => row?.value, collections, format);
  }

  /**
   * Key / value pairs whose key starts with `key` and value with `value` (case insensitive); exact.key /
   * exact.value: that field must be the whole text instead.
   */
  getEntries(key = "", value = "", skip = 0, limit = this.suggestionsPageSize(), exact: { key?: boolean; value?: boolean } = {}, collections?: string[], format?: string): Promise<SuggestionsPage<SuggestionEntry>> {
    const params: Record<string, string> = { key, value };
    if (exact.key) params["exactKey"] = "true";
    if (exact.value) params["exactValue"] = "true";
    return this.suggestionsPage("entries", params, skip, limit, (row: any) => row && row.key !== undefined ? { key: String(row.key), value: String(row.value) } : undefined, collections, format);
  }

  /**
   * Keys whose values are not (all) suggested: the Source-Connector does not index them for some sources (e.g. the
   * datapoints' `value`, hundreds of thousands of distinct numbers). [] when unavailable (older Query-Engine).
   */
  getKeysWithValuesNotIndexed(collections?: string[]): Promise<string[]> {
    if (collections && !collections.length) return Promise.resolve([]); // no collection chosen: nothing to warn about
    const params = new HttpParams({ fromObject: collections ? { collections: collections.join(",") } : {} });
    return firstValueFrom(this.http.get<any>(`${this.queryEngineBaseUrl}/api/keys/notIndexed`, { params }))
      .then(res => (Array.isArray(res?.keys) ? res.keys.filter((k: any) => typeof k === "string") : []))
      .catch(() => []);
  }

  /**
   * The collections the Query-Engine offers (GET /api/collections); [] for an older Query-Engine without them (the
   * frontend then shows no choice and sends no `collections`).
   */
  getCollections(): Promise<CollectionInfo[]> {
    const positive = (n: any) => Number.isInteger(n) && n > 0 ? n : undefined;
    return firstValueFrom(this.http.get<any>(`${this.queryEngineBaseUrl}/api/collections`))
      .then(res => {
        this.queryEngineLimits = { advancedSearch: positive(res?.limits?.advancedSearch), suggestions: positive(res?.limits?.suggestions) };
        const known: AggregateType[] = ['count', 'distinct', 'stats', 'fields', 'sample', 'pipeline'];
        this.aggregationTypes = Array.isArray(res?.aggregations) ? known.filter(type => res.aggregations.includes(type)) : [];
        return res;
      })
      .then(res => (Array.isArray(res?.collections) ? res.collections : [])
        .filter((c: any) => typeof c?.id === "string")
        .map((c: any) => ({ id: c.id, advancedSearch: c.advancedSearch !== false, simpleSearch: c.simpleSearch !== false, ...(typeof c.default === "boolean" ? { default: c.default } : {}), ...(typeof c.sql === "boolean" ? { sql: c.sql } : {}) })))
      .catch(() => []);
  }

  /** Whether the AI search is on (GET /api/ai/info); off for an older Query-Engine or when it does not answer. */
  getAiInfo(): Promise<AiInfo> {
    return firstValueFrom(this.http.get<any>(`${this.queryEngineBaseUrl}/api/ai/info`))
      .then(res => ({
        enabled: res?.enabled === true,
        server: res?.server && typeof res.server.model === "string" ? { provider: String(res.server.provider), model: res.server.model } : null,
        personalKeys: res?.personalKeys === true,
        providers: Array.isArray(res?.providers) ? res.providers.filter((p: any) => typeof p === "string") : []
      }))
      .catch(() => ({ enabled: false, server: null, personalKeys: false, providers: [] }));
  }

  /**
   * A request in words -> a search proposed by the LLM (POST /api/ai/search). `llm`: the model of the user (sent with each
   * request and never kept by the Query-Engine); none: the one of the server. Rejects with the text of the error.
   */
  aiSearch(messages: AiMessage[], visibility: string, options: { collections?: string[]; llm?: AiOwnModel; lang?: string } = {}): Promise<AiAnswer> {
    const body = { messages, ...(options.collections ? { collections: options.collections } : {}), ...(options.llm ? { llm: options.llm } : {}), ...(options.lang ? { lang: options.lang } : {}) };
    return firstValueFrom(this.http.post<any>(`${this.queryEngineBaseUrl}/api/ai/search`, body, { headers: new HttpHeaders(definedHeaders({ visibility })) }))
      .then(res => ({
        reply: typeof res?.reply === "string" ? res.reply : "",
        query: res?.query && typeof res.query.mode === "string" ? res.query : null,
        warnings: Array.isArray(res?.warnings) ? res.warnings : [],
        dropped: Array.isArray(res?.dropped) ? res.dropped.filter((d: any) => typeof d === "string") : [],
        ...(typeof res?.model === "string" ? { model: res.model } : {})
      }))
      .catch(error => {
        const detail = typeof error?.error === "string" && error.error ? error.error : error?.message || String(error);
        throw new Error(detail);
      });
  }

  /**
   * Page size of the Advanced search: config.json "advancedSearchPageSize" (a positive integer), else
   * ADVANCED_SEARCH_PAGE_SIZE; at most what the Query-Engine accepts.
   */
  advancedSearchPageSize(): number {
    return this.pageSize("advancedSearchPageSize", ADVANCED_SEARCH_PAGE_SIZE, this.queryEngineLimits.advancedSearch);
  }

  /** Page size of the suggestions: config.json "suggestionsPageSize", else SUGGESTIONS_PAGE_SIZE; capped the same way. */
  suggestionsPageSize(): number {
    return this.pageSize("suggestionsPageSize", SUGGESTIONS_PAGE_SIZE, this.queryEngineLimits.suggestions);
  }

  private pageSize(setting: string, fallback: number, max?: number): number {
    const configured = Number(this.configService.getSettings(setting, null));
    const size = Number.isInteger(configured) && configured > 0 ? configured : fallback;
    return max ? Math.min(size, max) : size;
  }

  private queryExamples?: Promise<QueryExamples>;

  /** assets/query-examples.json, read once; {} when missing or invalid (the built-in examples are used). */
  getQueryExamples(): Promise<QueryExamples> {
    const text = (q: any) => typeof q === "string" ? q : Array.isArray(q) && q.every(l => typeof l === "string") ? q.join("\n") : undefined;
    const list = (items: any, field: "sql" | "query") => Array.isArray(items)
      ? items.map(e => ({ label: typeof e?.label === "string" ? e.label : undefined, [field]: text(e?.[field]) }))
        .filter((e: any) => e.label && e[field])
      : undefined;
    this.queryExamples ??= firstValueFrom(this.http.get<any>("./assets/query-examples.json"))
      .then(file => {
        const examples: QueryExamples = {};
        const sql = list(file?.sql, "sql");
        const graphql = list(file?.graphql, "query");
        if (sql) examples.sql = sql as QueryExamples["sql"];
        if (graphql) examples.graphql = graphql as QueryExamples["graphql"];
        return examples;
      })
      .catch(() => ({}));
    return this.queryExamples;
  }

  /** Label of a collection: config.json "collectionLabels", else DEFAULT_COLLECTION_LABELS, else its id. */
  collectionLabel(id: string): string {
    const labels = this.configService.getSettings("collectionLabels", null);
    return (labels && typeof labels[id] === "string" && labels[id]) || DEFAULT_COLLECTION_LABELS[id] || id;
  }

  // collections: [] (no collection chosen) -> no suggestions, without asking (the Query-Engine would read an empty
  // list as "not given", i.e. its default collections); undefined -> all of them
  private async suggestionsPage<T>(path: string, search: Record<string, string>, skip: number, limit: number, pick: (row: any) => T | undefined, collections?: string[], format?: string): Promise<SuggestionsPage<T>> {
    if (collections && !collections.length) return { items: [], hasMore: false };
    const params = new HttpParams({ fromObject: { ...search, limit: String(limit), skip: String(skip), ...(collections ? { collections: collections.join(",") } : {}), ...(format ? { format } : {}) } });
    const res: any = await firstValueFrom(this.http.get<any>(`${this.queryEngineBaseUrl}/api/${path}`, { params }));
    // a Query-Engine without pages answers the whole list, or ["Too many suggestions..."]
    const rows: any[] = Array.isArray(res) ? res.filter(row => typeof row !== "string") : (res?.items ?? []);
    const items = rows.map(pick).filter((item): item is T => item !== undefined && item !== null);
    return { items, hasMore: Array.isArray(res) ? res.some(row => typeof row === "string") : !!res?.hasMore };
  }
}
