import { beforeEach, describe, expect, it, vi } from 'vitest';
import { of, throwError, map } from 'rxjs';
import { HttpHeaders, HttpResponse } from '@angular/common/http';
import { DefaultUrlSerializer } from '@angular/router';

import { QueryEngineComponent } from './query-engine.component';
import { BeopenAPIService, QueryWarning } from '../../services/be-open.service';

const TOO_MANY = ['Too many suggestions. Type some characters in order to reduce them'];

// the "Search in" choice is remembered in localStorage: every test starts from scratch
beforeEach(() => localStorage.clear());

interface Backend {
  keys?: any;                                   // GET /api/keys
  values?: any;                                 // GET /api/values
  notIndexed?: any;                             // GET /api/keys/notIndexed
  collections?: any;                            // GET /api/collections
  entries?: (key: string) => any;               // GET /api/entries?key=...
  query?: (format: string | null, body: any) => any; // POST /api/query (Advanced search), by format param and body
  fail?: RegExp;                                // urls that answer with an error
  limits?: QueryWarning[];                      // GET /api/query/simple/limits
  warningsHeader?: string;                      // X-Query-Warnings of the query responses
  graphql?: (query: string) => any;             // POST /graphql, by document
  examples?: any;                               // GET assets/query-examples.json
  ai?: any;                                     // GET /api/ai/info
}

// Real BeopenAPIService on a fake HttpClient: the component's requests go through the real request builders.
function fakeHttp(backend: Backend) {
  const requests: any[] = [];
  const answer = (url: string, value: () => any) => backend.fail?.test(url) ? throwError(() => new Error('HTTP 500')) : of(value());
  return {
    requests,
    get: (url: string, options?: any) => answer(url, () => {
      requests.push({ method: 'GET', url, options });
      if (url.includes('query-examples.json')) return backend.examples ?? {};
      if (url.includes('/api/collections')) return backend.collections ?? [];
      if (url.includes('/api/keys/notIndexed')) return backend.notIndexed ?? { keys: [] };
      if (url.includes('/api/keys')) return backend.keys ?? [];
      if (url.includes('/api/values')) return backend.values ?? [];
      if (url.includes('/api/entries')) return backend.entries?.(options.params.get('key')) ?? [];
      if (url.includes('/api/user')) return { email: 'anna@demetrix.it' };
      if (url.includes('/api/query/simple/limits')) return { warnings: backend.limits ?? [] };
      if (url.includes('/api/ai/info')) return backend.ai ?? { enabled: false };
      return [];
    }),
    request: (method: string, url: string, options: any) => {
      requests.push({ method, url, options });
      const reply = url.endsWith('/graphql')
        ? () => { const r = backend.graphql?.(options.body.query); if (r instanceof Error) throw r; return r ?? { data: null }; }
        : () => backend.query?.(options.params.get('format'), options.body) ?? [];
      return answer(url, reply).pipe(map(body =>
        new HttpResponse({ body, headers: new HttpHeaders(backend.warningsHeader ? { 'X-Query-Warnings': backend.warningsHeader } : {}) })));
    },
  };
}

// url: the address of the page (its query params through the real Angular parser), e.g. '/?key=a&value=1'
function create({ backend = {} as Backend, settings = {}, token = null as string | null, translation = {} as any, url = '/', loggedIn = undefined as boolean | undefined } = {}) {
  const allSettings: any = { beopenApiBaseUrl: 'http://qe', ...settings };
  const config = {
    getSettings: (key?: string, defaultValue?: any) => !key ? allSettings : (allSettings[key] ?? defaultValue),
  };
  const http = fakeHttp(backend);
  const api = new BeopenAPIService(http as any, config as any);
  const auth = { accessToken: () => of(token), accessTokenNow: () => token, ...(loggedIn === undefined ? {} : { authenticated$: of(loggedIn) }) };
  const shared = { userRoles$: of([]) };
  const toast = { show: vi.fn() };
  const comp = new QueryEngineComponent(
    {} as any, api, translation, toast as any, {} as any, shared as any, { BucketObjectsPush: () => { } } as any, auth as any, config as any,
    { nativeElement: document.createElement('div') } as any,
    { snapshot: { queryParamMap: new DefaultUrlSerializer().parse(url).queryParamMap } } as any,
  );
  comp.visibility = 'public';
  return { comp, http, api, toast };
}

describe('the current user', () => {
  const b64 = (o: any) => btoa(JSON.stringify(o)).replace(/=+$/, '').replace(/\+/g, '-').replace(/\//g, '_');
  const jwt = (claims: any) => b64({ alg: 'RS256' }) + '.' + b64(claims) + '.sig';

  it('userFromToken: from the claims of the access token, no request to /api/user, no toast without login', async () => {
    const { comp, http, toast } = create({ settings: { userFromToken: true }, token: jwt({ sub: 'u1', email: 'anna@demetrix.it', preferred_username: 'anna', locale: 'it' }) });
    comp.getUser();
    expect([comp.email, comp.beopenUser.username, comp.beopenUser.id]).toEqual(['anna@demetrix.it', 'anna', 'u1']);
    expect(http.requests.some(r => /\/api\/user$/.test(r.url))).toBe(false);
    const anonymous = create({ settings: { userFromToken: true }, token: null });
    anonymous.comp.getUser();
    expect([anonymous.comp.email, anonymous.comp.beopenUser]).toEqual([null, undefined]);
    expect(anonymous.toast.show).not.toHaveBeenCalled();
    expect(toast.show).not.toHaveBeenCalled();
  });

  it('the user API: {userInfoBaseUrl}/api/user, else {beopenApiBaseUrl}/api/user (old name); neither: from the token', () => {
    const apiUser = (settings: any) => {
      const { comp, http } = create({ settings: { beopenApiBaseUrl: undefined, ...settings }, token: jwt({ email: 'anna@demetrix.it' }) });
      comp.getUser();
      return { asked: http.requests.filter(r => /\/api\/user$/.test(r.url)).map(r => r.url), email: comp.email };
    };
    expect(apiUser({ userInfoBaseUrl: 'http://users', beopenApiBaseUrl: 'http://be' }).asked).toEqual(['http://users/api/user']);
    expect(apiUser({ beopenApiBaseUrl: 'http://be' }).asked).toEqual(['http://be/api/user']);
    expect(apiUser({})).toEqual({ asked: [], email: 'anna@demetrix.it' });
  });

  it('userFromToken: unreadable tokens give no user; non ASCII claims decoded', () => {
    for (const token of [undefined, '', 'abc', 'a.%%%.c', 'a.' + b64('x') + '.c'])
      expect(QueryEngineComponent.userFromToken(token)).toBeUndefined();
    const name = 'Nicolò';
    const claims = btoa(String.fromCharCode(...new TextEncoder().encode(JSON.stringify({ preferred_username: name })))).replace(/=+$/, '');
    expect(QueryEngineComponent.userFromToken('h.' + claims + '.s')?.username).toBe(name);
  });
});

describe('startup', () => {
  const suggestionRequests = (requests: any[]) => requests.filter(r => /\/api\/(keys|values|entries)(\?|$)/.test(r.url))
    .map(r => [r.url.replace('http://qe/api/', ''), r.options.params.get('skip'), r.options.params.get('limit')]);

  it('preloads the first page of keys and of values, for the autocompletes', async () => {
    const { comp, http } = create({ backend: { keys: { items: [{ key: 'city' }], hasMore: true }, values: { items: [{ value: 'Rome' }], hasMore: false } } });
    await comp.ngOnInit();
    expect(await comp.preloadedKeys).toEqual({ items: ['city'], hasMore: true });
    expect(await comp.preloadedValues).toEqual({ items: ['Rome'], hasMore: false });
    expect(suggestionRequests(http.requests)).toEqual([['keys', '0', '100'], ['values', '0', '100']]);
  });

  it('the demo uses the preloaded keys; then the suggestions follow the file type of its pair', async () => {
    const { comp, http } = create({ backend: { keys: [{ key: 'city' }], entries: key => [{ key, value: 'Rome' }], query: () => [{}] } });
    await comp.ngOnInit();
    await comp.demo();
    expect(comp.lines[0]).toEqual({ key: 'city', value: 'Rome', type: 'String' });
    expect(comp.type).toBe('JSON');
    const keysFormats = http.requests.filter(r => /\/api\/keys(\?|$)/.test(r.url)).map(r => r.options.params.get('format'));
    expect(keysFormats).toEqual(['object', 'JSON']); // preloaded (no file type: top-level fields), then JSON
  });

  it('the suggestions follow the file type of the Advanced search; all of them in the other modes', async () => {
    const { comp, http } = create({ backend: { keys: { items: [], hasMore: false }, values: { items: [], hasMore: false } } });
    await comp.ngOnInit();
    comp.setType('CSV');
    comp.setType('CSV'); // unchanged: not read again
    comp.setType('GeoJSON');
    comp.setMode('Simple search');
    const formats = http.requests.filter(r => /\/api\/keys(\?|$)/.test(r.url)).map(r => r.options.params.get('format'));
    expect(formats).toEqual(['object', 'CSV', 'GeoJSON', null]);
    expect(comp.suggestionFormat).toBeUndefined();
  });

  it('a failed preload is not an error (the autocompletes read the page when needed)', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => { });
    const { comp } = create({ backend: { fail: /api\/(keys|values)/ } });
    await comp.ngOnInit();
    await expect(comp.preloadedKeys).rejects.toThrow();
    await new Promise(resolve => setTimeout(resolve)); // no unhandled rejection
  });
});

describe('demo', () => {
  it('fills the form with a real key/value pair and the format that finds it', async () => {
    const { comp } = create({
      backend: {
        keys: [{ key: 'city' }],
        entries: key => [{ key, value: 'Rome' }, { key: key + 'Code', value: 'RM' }],
        query: format => format == 'CSV' ? [{ name: 'f.csv' }] : [],
      },
    });
    await comp.demo();
    expect(comp.lines).toEqual([{ key: 'city', value: 'Rome', type: 'String' }]);
    expect(comp.type).toBe('CSV');
    expect(comp.demoLoading).toBe(false);
  });

  it('prefers data keys over the technical ones added by the Source-Connector', async () => {
    const tried: string[] = [];
    const { comp } = create({
      backend: {
        keys: [{ key: 'source' }, { key: 'sourceId' }, { key: 'color' }],
        entries: key => { tried.push(key); return [{ key, value: key == 'color' ? 'red' : 'x' }]; },
        query: () => [{}],
      },
    });
    await comp.demo();
    expect(tried[0]).toBe('color');
    expect(comp.lines[0]).toEqual({ key: 'color', value: 'red', type: 'String' });
  });

  it('skips keys without values, and long/JSON values when short ones exist', async () => {
    const { comp } = create({
      backend: {
        keys: [{ key: 'empty' }, { key: 'k' }],
        entries: key => key == 'empty' ? [] : [{ key, value: { nested: true } }, { key, value: 'x'.repeat(100) }, { key, value: 'short' }],
        query: () => [{}],
      },
    });
    await comp.demo();
    expect(comp.lines[0].value).toBe('short');
  });

  it('falls back to the hardcoded example when the backend has too many keys or fails', async () => {
    for (const backend of [{ keys: TOO_MANY }, { fail: /api\/keys/ }, { keys: [] }]) {
      const { comp } = create({ backend });
      await comp.demo();
      expect(comp.lines).toEqual([{ key: 'a', value: 'a1', type: 'String' }]);
      expect(comp.type).toBe('JSON');
    }
  });
});

describe('"Generate curl / fetch / axios"', () => {
  it('Advanced search: the request "Apply Query" would send, without auth when it is disabled', () => {
    const { comp } = create();
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.type = 'JSON';
    comp.refreshSnippet();
    expect(comp.snippetCode).toContain(`curl -X POST 'http://qe/api/query?format=JSON'`); // the filters in the body only
    expect(comp.snippetCode).toContain('"city": "Rome"');
    expect(comp.snippetCode).toContain('"limit": 50');   // the first page, like "Apply Query"
    expect(comp.snippetCode).not.toContain('Authorization');
  });

  it('"Find all": no filters', () => {
    const { comp } = create();
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.snippetFindAll = true;
    comp.refreshSnippet();
    expect(comp.snippetCode).toContain('"mongoQuery": {}');
  });

  it('auth enabled: <TOKEN> placeholder by default, the real token only on request', () => {
    const { comp } = create({ settings: { enableAuthentication: true }, token: 'eyJ.real.token' });
    comp.refreshSnippet();
    expect(comp.snippetCode).toContain(`Authorization: Bearer <TOKEN>`);
    expect(comp.snippetTokenNote).toMatch(/Replace <TOKEN>/);
    comp.snippetIncludeToken = true;
    comp.refreshSnippet();
    expect(comp.snippetCode).toContain('Authorization: Bearer eyJ.real.token');
    expect(comp.snippetTokenNote).toMatch(/do not share/);
  });

  it('auth enabled but no token stored: placeholder', () => {
    const { comp } = create({ settings: { enableAuthentication: true }, token: null });
    comp.snippetIncludeToken = true;
    comp.refreshSnippet();
    expect(comp.snippetCode).toContain('Bearer <TOKEN>');
  });

  it('other languages and modes', () => {
    const { comp } = create();
    comp.setMode('Simple search');
    comp.value = 'Rome';
    comp.setSnippetLang('fetch');
    expect(comp.snippetCode).toContain('await fetch("http://qe/api/query?value=Rome"');
    expect(comp.snippetFileName).toBe('query-engine-request.mjs');

    comp.setMode('Query GraphQL');
    comp.graphqlText = '{ sources { id } }';
    comp.setSnippetLang('axios');
    expect(comp.snippetCode).toContain('url: "http://qe/graphql"');
    expect(comp.snippetCode).toContain('"query": "{ sources { id } }"');

    comp.setMode('Query SQL');
    comp.sqlQuery = 'SELECT * FROM publicdata';
    comp.setSnippetLang('curl');
    expect(comp.snippetCode).toContain('"query": "SELECT * FROM publicdata"');
    expect(comp.snippetFileName).toBe('query-engine-request.sh');
  });
});

describe('Simple search warnings', () => {
  const limits: QueryWarning[] = [
    { kind: 'config', code: 'MINIO_DISABLED', message: 'MinIO files are not searched' },
    { kind: 'config', code: 'ORION_DISABLED', message: 'Orion sources are not searched' },
    { kind: 'config', code: 'API_EXCLUDED', source: 'Huge', message: 'API "Huge" is not searched' },
  ];
  const flush = () => new Promise(resolve => setTimeout(resolve));

  it('loads the configuration limits at startup', async () => {
    const { comp } = create({ backend: { limits } });
    await comp.ngOnInit();
    await flush();
    expect(comp.simpleSearchLimits).toEqual(limits);
  });

  it('API / Orion limits only matter for public data (or with authentication disabled)', async () => {
    const { comp } = create({ backend: { limits }, settings: { enableAuthentication: true } });
    await comp.ngOnInit();
    await flush();
    comp.visibility = 'private';
    expect(comp.shownSimpleSearchLimits.map(w => w.code)).toEqual(['MINIO_DISABLED']);
    comp.visibility = 'public';
    expect(comp.shownSimpleSearchLimits.length).toBe(3);
    comp.authEnabled = false;
    comp.visibility = 'private';
    expect(comp.shownSimpleSearchLimits.length).toBe(3);
  });

  it('a Query-Engine without the limits endpoint: no limits shown', async () => {
    const { comp } = create({ backend: { fail: /simple\/limits/ } });
    await comp.ngOnInit();
    await flush();
    expect(comp.simpleSearchLimits).toEqual([]);
  });

  it('warningText: the translation with {{source}}, else the backend message', () => {
    const translation = { instant: (key: string, p: any) => key === 'Simple search warning API_EXCLUDED' ? `API ${p.source} esclusa` : key };
    const { comp } = create({ translation });
    expect(comp.warningText(limits[2])).toBe('API Huge esclusa');
    expect(comp.warningText(limits[1])).toBe('Orion sources are not searched');
    expect(create().comp.warningText(limits[2])).toBe('API "Huge" is not searched'); // no translation service
  });

  it('runtime warnings of a search become a toast; configuration ones do not', async () => {
    const warnings: QueryWarning[] = [
      { kind: 'config', code: 'ORION_DISABLED', message: 'Orion sources are not searched' },
      { kind: 'runtime', code: 'API_ERROR', source: 'Weather', message: 'API "Weather" could not be searched (HTTP 500)' },
    ];
    const { comp, toast } = create({ backend: { warningsHeader: encodeURIComponent(JSON.stringify(warnings)), query: () => [{ name: 'x' }] } });
    await comp.ngOnInit();
    comp.setMode('Simple search');
    comp.value = 'Rome';
    comp.minioQuery(false);
    await flush();
    expect(toast.show).toHaveBeenCalledTimes(1);
    const [status, , text] = toast.show.mock.calls[0];
    expect(status).toBe('warning');
    expect(text).toBe('API "Weather" could not be searched (HTTP 500)');
    comp.ngOnDestroy();
  });
});

describe('example queries of assets/query-examples.json', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));

  it('"sql" replaces the built-in SQL examples (a query can be a list of lines); "graphql" is added at the end', async () => {
    const examples = {
      sql: [{ label: 'Mine', sql: ['SELECT *', 'FROM mine'] }, { label: 'no query' }, { sql: 'no label' }],
      graphql: [{ label: 'Extra', query: 'query { surveys }' }],
    };
    const { comp } = create({ backend: { examples } });
    await comp.ngOnInit();
    await flush();
    expect(comp.sqlExamples).toEqual([{ label: 'Mine', sql: 'SELECT *\nFROM mine' }]);
    expect(comp.fallbackGqlExamples.at(-1)).toEqual({ label: 'Extra', query: 'query { surveys }' });
    await comp.loadGraphqlExamples();
    expect(comp.graphqlExamples!.at(-1)!.label).toBe('Extra');
  });

  it('no file (or no list): the built-in examples', async () => {
    const { comp } = create({ backend: { fail: /query-examples/ } });
    await comp.ngOnInit();
    await flush();
    expect(comp.sqlExamples.map(e => e.label)).toEqual(['All records - sources', 'A field of the records', 'A field at any depth (jsonpath)']);
    expect(comp.sqlExamples.some(e => e.sql.includes('jsonb_array_elements'))).toBe(false);
  });
});

describe('"Find all" in Simple search', () => {
  it('sends no search text, whatever is typed; "Apply Query" sends it', () => {
    const { comp, http } = create();
    comp.setMode('Simple search');
    comp.value = 'Rome';
    const queries = () => http.requests.filter(r => r.url.endsWith('/api/query'));
    comp.minioQuery(true);
    expect(queries()[0].options.params.get('value')).toBe('');
    comp.loading = null;
    comp.minioQuery(false);
    expect(queries()[1].options.params.get('value')).toBe('Rome');
  });

  it('the snippet follows the "Find all" option', () => {
    const { comp } = create();
    comp.setMode('Simple search');
    comp.value = 'Rome';
    comp.refreshSnippet();
    expect(comp.snippetCode).toContain('/api/query?value=Rome');
    comp.snippetFindAll = true;
    comp.refreshSnippet();
    expect(comp.snippetCode).toContain(`/api/query?value='`);
  });
});

describe('GraphQL examples from the real data', () => {
  const backend = (overrides: Partial<Record<'sources' | 'surveys', any>> = {}) => ({
    graphql: (query: string) => query.includes('DataSpaceExampleSources')
      ? overrides.sources ?? { data: { sample: [{ name: 'Bike lanes', doc: { city: 'Rome' } }], api: [{ name: 'Lanes', source: 'https://api/lanes' }] } }
      : overrides.surveys ?? { data: { surveys: ['NAMA_10R_3GDP'] } },
  });

  it('built when the GraphQL mode is opened, with the current visibility', async () => {
    const { comp, http } = create({ backend: backend() });
    expect(comp.graphqlExamples).toBeUndefined();
    comp.setMode('Query GraphQL');
    await new Promise(resolve => setTimeout(resolve));
    expect(comp.graphqlExamples!.map(e => e.label)).toEqual([
      'Available sources', 'API data only (Sources)', 'Sources with their data', 'All sources, all fields (find all)', 'Filter: city = Rome', 'Filter: city = Rome, all fields', 'Name contains "Bike"', 'Records of Lanes', 'Datapoints — NAMA_10R_3GDP',
    ]);
    expect(http.requests.filter(r => r.url.endsWith('/graphql')).every(r => r.options.headers.get('visibility') === 'public')).toBe(true);
  });

  it('read once per visibility', async () => {
    const { comp, http } = create({ backend: backend() });
    await comp.loadGraphqlExamples();
    await comp.loadGraphqlExamples();
    expect(http.requests.length).toBe(2); // sources + surveys
    comp.visibility = 'private';
    await comp.loadGraphqlExamples();
    expect(http.requests.length).toBe(4);
  });

  it('an older backend without `surveys` (HTTP 400): hardcoded datapoints examples', async () => {
    const { comp } = create({ backend: { ...backend({ surveys: new Error('HTTP 400') }) } });
    await comp.loadGraphqlExamples();
    expect(comp.graphqlExamples!.map(e => e.label)).toContain('PIL per inhabitant — Lovech');
    expect(comp.graphqlExamples!.map(e => e.label)).toContain('Filter: city = Rome');
  });

  it('backend unreachable: all the hardcoded examples', async () => {
    const { comp } = create({ backend: { fail: /graphql/ } });
    await comp.loadGraphqlExamples();
    expect(comp.graphqlExamples).toEqual(comp.fallbackGqlExamples);
  });
});

describe('Advanced search results, one page at a time', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));
  // n results, served in pages ({ results, hasMore }), or all at once without a page (an older Query-Engine)
  const paged = (n: number, pages = true) => (_format: string | null, body: any) => {
    const all = Array.from({ length: n }, (_, i) => ({ name: 'r' + i, json: [{ i }] }));
    if (!pages || !body?.page) return all;
    const { limit, skip = 0 } = body.page;
    return { results: all.slice(skip, skip + limit), hasMore: n > skip + limit, skip, limit };
  };
  const queries = (requests: any[]) => requests.filter(r => r.method === 'POST' && r.url.endsWith('/api/query')).map(r => r.options.body);

  it('config.json advancedSearchPageSize: the size of every page, "Load more results" included', async () => {
    const { comp, http } = create({ backend: { query: paged(7) }, settings: { advancedSearchPageSize: 5 } });
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.minioQuery(false);
    await flush();
    comp.loadMoreResults();
    await flush();
    expect(queries(http.requests).map(q => q.page)).toEqual([{ limit: 5, skip: 0 }, { limit: 5, skip: 5 }]);
    expect(comp.extractedElements.length).toBe(7);
    expect(comp.hasMoreResults).toBe(false);
  });

  it('"Apply Query" asks for the first page; "Load more results" appends the next ones, until there are no more', async () => {
    const { comp, http } = create({ backend: { query: paged(120) } });
    const more: boolean[] = [];
    const loading: boolean[] = [];
    let shown: any[] = [];
    comp.hasMoreResultsChange.subscribe(m => more.push(m));
    comp.loadingChange.subscribe(l => loading.push(l));
    comp.extractedElementsChange.subscribe(e => shown = e);
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.minioQuery(false);
    await flush();
    expect(shown.length).toBe(50);
    expect(comp.hasMoreResults).toBe(true);

    comp.lines = [{ key: 'other', value: 'x', type: 'String' }]; // the next pages are of the query on screen
    comp.loadMoreResults();
    await flush();
    comp.loadMoreResults();
    await flush();
    expect(shown.map(e => e.name)).toEqual(Array.from({ length: 120 }, (_, i) => 'r' + i));
    expect(comp.hasMoreResults).toBe(false);
    comp.loadMoreResults(); // nothing more: no request
    expect(queries(http.requests)).toEqual([
      { mongoQuery: { city: 'Rome' }, page: { limit: 50, skip: 0 } },
      { mongoQuery: { city: 'Rome' }, page: { limit: 50, skip: 50 } },
      { mongoQuery: { city: 'Rome' }, page: { limit: 50, skip: 100 } },
    ]);
    expect(more).toEqual([true, false]);
    expect(loading).toEqual([true, false]); // "Load more results" does not fade the results on screen
  });

  it('a new query starts again from the first page', async () => {
    const { comp } = create({ backend: { query: paged(60) } });
    comp.minioQuery(true);
    await flush();
    comp.loadMoreResults();
    await flush();
    expect(comp.extractedElements.length).toBe(60);
    comp.minioQuery(true);
    await flush();
    expect(comp.extractedElements.length).toBe(50);
    expect(comp.hasMoreResults).toBe(true);
  });

  it('a Query-Engine without pages answers everything: no "Load more results"', async () => {
    const { comp } = create({ backend: { query: paged(70, false) } });
    comp.minioQuery(true);
    await flush();
    expect(comp.extractedElements.length).toBe(70);
    expect(comp.hasMoreResults).toBe(false);
  });

  it('Simple search and GraphQL have no pages', async () => {
    const { comp, http } = create({ backend: { query: paged(120), graphql: () => ({ data: { sources: [] } }) } });
    comp.minioQuery(true);
    await flush();
    expect(comp.hasMoreResults).toBe(true);
    comp.setMode('Simple search');
    comp.minioQuery(true);
    await flush();
    expect(http.requests.at(-1).options.body).toBeUndefined();
    expect(comp.hasMoreResults).toBe(false);
    comp.setMode('Advanced search');
    comp.minioQuery(true);
    await flush();
    comp.setMode('Query GraphQL');
    comp.graphqlText = '{ sources { id } }';
    comp.minioQuery(false);
    await flush();
    expect(comp.hasMoreResults).toBe(false);
  });
});

describe('keys whose values are not suggested', () => {
  it('read at startup: the rows with that key warn (exact key only)', async () => {
    const { comp } = create({ backend: { notIndexed: { keys: ['value'] } } });
    await comp.ngOnInit();
    await new Promise(resolve => setTimeout(resolve));
    expect(comp.valuesNotSuggested('value')).toBe(true);
    expect(comp.valuesNotSuggested('Value')).toBe(false);
    expect(comp.valuesNotSuggested('region')).toBe(false);
    expect(comp.valuesNotSuggested(undefined)).toBe(false);
  });

  it('an older Query-Engine without the endpoint: no warnings', async () => {
    const { comp } = create({ backend: { fail: /keys\/notIndexed/ } });
    await comp.ngOnInit();
    await new Promise(resolve => setTimeout(resolve));
    expect(comp.keysWithValuesNotSuggested.size).toBe(0);
  });
});

describe('collections ("Search in")', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));
  const COLLECTIONS = { collections: [
    { id: 'api', advancedSearch: true, simpleSearch: true },
    { id: 'orion', advancedSearch: true, simpleSearch: false },
    { id: 'minio', advancedSearch: true, simpleSearch: true },
  ] };
  const queries = (requests: any[]) => requests.filter(r => r.method === 'POST' && r.url.endsWith('/api/query')).map(r => r.options.body);

  it('Query SQL: the collections not copied to PostgreSQL are named (none with an older Query-Engine)', async () => {
    const withSql = { collections: COLLECTIONS.collections.map(c => ({ ...c, sql: c.id !== 'orion' })) };
    const { comp } = create({ backend: { collections: withSql }, settings: { collectionLabels: { orion: 'Eurostat' } } });
    await comp.ngOnInit();
    expect(comp.collectionsNotInSql).toEqual(['Eurostat']);
    const older = create({ backend: { collections: COLLECTIONS } });
    await older.comp.ngOnInit();
    expect(older.comp.collectionsNotInSql).toEqual([]);
  });

  it('Query GraphQL: the collections not stored in MongoDB are named', async () => {
    const noMinio = { collections: COLLECTIONS.collections.map(c => ({ ...c, advancedSearch: c.id !== 'minio' })) };
    const { comp } = create({ backend: { collections: noMinio } });
    await comp.ngOnInit();
    expect(comp.collectionsNotInMongo).toEqual(['MinIO']);
  });

  it('the collections of the Query-Engine with their labels; all selected the first time', async () => {
    const { comp } = create({ backend: { collections: COLLECTIONS }, settings: { collectionLabels: { orion: 'Eurostat' } } });
    await comp.ngOnInit();
    await flush();
    expect(comp.collectionOptions.map(c => [c.id, c.label])).toEqual([['api', 'Sources'], ['orion', 'Eurostat'], ['minio', 'MinIO']]);
    expect(comp.collectionsFor('Advanced search')).toEqual(['api', 'orion', 'minio']);
    expect(comp.collectionsFor('Simple search')).toEqual(['api', 'minio']); // Orion not in the Simple search
  });

  it('never chosen in this browser: the Query-Engine defaults (queryOptions.defaultCollections), also for the suggestions', async () => {
    const withDefaults = { collections: COLLECTIONS.collections.map(c => ({ ...c, default: c.id !== 'orion' })) };
    const { comp, http } = create({ backend: { collections: withDefaults } });
    await comp.ngOnInit();
    expect(comp.selectedCollections).toEqual(['api', 'minio']);
    expect(comp.collectionsFor('Advanced search')).toEqual(['api', 'minio']);
    const keys = http.requests.filter(r => r.url.endsWith('/api/keys'));
    expect(keys.map(r => r.options.params.get('collections'))).toEqual(['api,minio']); // read once, with the defaults
    expect(localStorage.getItem('qe.selectedCollections')).toBeNull(); // not a choice of the user
  });

  it('a choice saved in this browser wins over the defaults', async () => {
    localStorage.setItem('qe.selectedCollections', JSON.stringify(['orion']));
    const withDefaults = { collections: COLLECTIONS.collections.map(c => ({ ...c, default: c.id !== 'orion' })) };
    const { comp } = create({ backend: { collections: withDefaults } });
    await comp.ngOnInit();
    await flush();
    expect(comp.selectedCollections).toEqual(['orion']);
  });

  it('an older Query-Engine: no choice, nothing sent', async () => {
    const { comp, http } = create({ backend: { query: () => [] } });
    await comp.ngOnInit();
    await flush();
    expect(comp.collectionOptions).toEqual([]);
    expect(comp.collectionsFor()).toBeUndefined();
    comp.minioQuery(true);
    await flush();
    expect(queries(http.requests)[0].collections).toBeUndefined();
  });

  it('the choice: sent with the queries and the suggestions, remembered in the browser', async () => {
    const { comp, http } = create({ backend: { collections: COLLECTIONS, query: () => ({ results: [], hasMore: false, next: {} }) } });
    await comp.ngOnInit();
    await flush();
    comp.toggleCollection('orion');
    comp.toggleCollection('minio');
    expect(JSON.parse(localStorage.getItem('qe.selectedCollections')!)).toEqual(['api']);
    comp.minioQuery(true);
    await flush();
    expect(queries(http.requests).at(-1).collections).toEqual(['api']);
    const keys = http.requests.filter(r => r.url.endsWith('/api/keys')).at(-1);
    expect(keys.options.params.get('collections')).toBe('api'); // re-preloaded with the new choice
    expect(create().comp.selectedCollections).toEqual(['api']); // a new page starts from the remembered choice
  });

  it('another collection of the Query-Engine (sql): its pill and label, selected by default, its choice remembered', async () => {
    const withSql = { collections: [...COLLECTIONS.collections, { id: 'sql', advancedSearch: true, simpleSearch: false }], ...{} };
    const { comp, http } = create({ backend: { collections: withSql, query: () => ({ results: [], hasMore: false, next: {} }) } });
    await comp.ngOnInit();
    await flush();
    expect(comp.collectionOptions.map(c => [c.id, c.label])).toEqual([['api', 'Sources'], ['orion', 'Datapoints'], ['minio', 'MinIO'], ['sql', 'Databases']]);
    expect(comp.collectionsFor('Advanced search')).toEqual(['api', 'orion', 'minio', 'sql']);
    expect(comp.collectionsFor('Simple search')).toEqual(['api', 'minio']);
    comp.toggleCollection('api');
    comp.toggleCollection('orion');
    comp.toggleCollection('minio');
    expect(JSON.parse(localStorage.getItem('qe.selectedCollections')!)).toEqual(['sql']);
    comp.minioQuery(true);
    await flush();
    expect(queries(http.requests).at(-1).collections).toEqual(['sql']);
    // a new page: the saved sql kept; a Query-Engine that no longer lists it: not sent
    const again = create({ backend: { collections: withSql } });
    expect(again.comp.selectedCollections).toEqual(['sql']);
    const without = create({ backend: { collections: COLLECTIONS } });
    await without.comp.ngOnInit();
    await flush();
    expect(without.comp.collectionsFor('Advanced search')).toEqual([]);
    // toggling keeps the order of the pills
    without.comp.toggleCollection('minio');
    without.comp.toggleCollection('api');
    expect(without.comp.selectedCollections).toEqual(['api', 'minio', 'sql']);
  });

  it('never chosen: a Query-Engine with defaults that include another collection', async () => {
    const withSql = { collections: [...COLLECTIONS.collections.map(c => ({ ...c, default: c.id === 'api' })), { id: 'sql', advancedSearch: true, simpleSearch: false, default: true }] };
    const { comp } = create({ backend: { collections: withSql } });
    await comp.ngOnInit();
    expect(comp.selectedCollections).toEqual(['api', 'sql']);
  });

  it('nothing selected for the mode: no query, buttons disabled', async () => {
    const { comp, http } = create({ backend: { collections: COLLECTIONS } });
    await comp.ngOnInit();
    await flush();
    for (const id of ['api', 'minio']) comp.toggleCollection(id);
    comp.setMode('Simple search');                 // only Orion selected, not searched by the Simple search
    expect(comp.noCollectionSelected).toBe(true);
    comp.minioQuery(true);
    expect(http.requests.filter(r => r.url.endsWith('/api/query'))).toEqual([]);
    comp.setMode('Advanced search');
    expect(comp.noCollectionSelected).toBe(false);
  });

  it('"Load more results": only the collections with more, from their `next`; each result labelled', async () => {
    const answers = [
      { results: [{ name: 'a1', _collection: 'api' }, { name: 'o1', _collection: 'orion' }], hasMore: true, next: { orion: 50 } },
      { results: [{ name: 'o2', _collection: 'orion' }], hasMore: false, next: {} },
    ];
    const { comp, http } = create({ backend: { collections: COLLECTIONS, query: () => answers.shift() } });
    await comp.ngOnInit();
    await flush();
    comp.minioQuery(true);
    await flush();
    comp.loadMoreResults();
    await flush();
    const [first, second] = queries(http.requests);
    expect(first.page).toEqual({ limit: 50, skip: 0 });
    expect([second.page, second.collections]).toEqual([{ limit: 50, skip: { orion: 50 } }, ['orion']]);
    expect(comp.extractedElements.map(e => [e.name, e.collection])).toEqual([['a1', 'Sources'], ['o1', 'Datapoints'], ['o2', 'Datapoints']]);
    expect(comp.extractedElements[0].element).toEqual({ name: 'a1' }); // _collection is not shown as data
    expect(comp.hasMoreResults).toBe(false);
  });

  it('Simple search limits: hidden for the collections left out, kept for those the Simple search cannot search', async () => {
    const limits: QueryWarning[] = [
      { kind: 'config', code: 'ORION_DISABLED', collection: 'orion', message: 'o' },
      { kind: 'config', code: 'API_EXCLUDED', collection: 'api', source: 'X', message: 'a' },
    ];
    const { comp } = create({ backend: { collections: COLLECTIONS, limits } });
    await comp.ngOnInit();
    await flush();
    expect(comp.shownSimpleSearchLimits.map(w => w.code)).toEqual(['ORION_DISABLED', 'API_EXCLUDED']);
    comp.toggleCollection('api'); // left out by the user: its limits don't matter
    expect(comp.shownSimpleSearchLimits.map(w => w.code)).toEqual(['ORION_DISABLED']);
    comp.toggleCollection('orion'); // not searchable by the Simple search (pill disabled): the warning says why
    expect(comp.shownSimpleSearchLimits.map(w => w.code)).toEqual(['ORION_DISABLED']);
  });

  it('a disabled pill says why, for its collection and mode', async () => {
    const translation = { instant: (key: string, p: any) => key.endsWith(' reason') ? `${p.collection}: ${key}` : key };
    const { comp } = create({ backend: { collections: COLLECTIONS }, translation });
    await comp.ngOnInit();
    const orion = comp.collectionOptions.find(c => c.id === 'orion')!;
    comp.setMode('Simple search');
    expect(comp.unavailableReason(orion)).toBe('Datapoints: Not searched by the Simple search reason');
    expect(comp.unavailableReason(orion, 'Advanced search')).toBe('Datapoints: Not searched by the Advanced search reason');
  });

  it('Simple search limits name the collection with its label', async () => {
    const translation = { instant: (key: string, p: any) => key === 'Simple search warning ORION_DISABLED' ? `${p.collection}: Orion` : key };
    const { comp } = create({ backend: { collections: COLLECTIONS }, settings: { collectionLabels: { orion: 'Eurostat' } }, translation });
    expect(comp.warningText({ kind: 'config', code: 'ORION_DISABLED', collection: 'orion', message: 'o' })).toBe('Eurostat: Orion');
    expect(comp.warningText({ kind: 'config', code: 'ORION_DISABLED', message: 'o' })).toBe('Eurostat: Orion'); // older Query-Engine
  });

  it('the snippet has the collections', async () => {
    const { comp } = create({ backend: { collections: COLLECTIONS } });
    await comp.ngOnInit();
    await flush();
    comp.toggleCollection('orion');
    comp.refreshSnippet();
    expect(comp.snippetCode).toContain('"collections": [');
    expect(comp.snippetCode).toContain('"api"');
    expect(comp.snippetCode).not.toContain('"orion"');
  });
});

describe('no collection selected', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));
  const COLLECTIONS = { collections: [
    { id: 'api', advancedSearch: true, simpleSearch: true, default: true },
    { id: 'orion', advancedSearch: true, simpleSearch: false, default: false },
    { id: 'minio', advancedSearch: true, simpleSearch: true, default: true },
  ] };
  const suggestionGets = (requests: any[]) => requests.filter(r => /\/api\/(keys|values|entries)(\/notIndexed)?$/.test(r.url));

  it('no suggestions at all, and no request for them', async () => {
    const { comp, http } = create({ backend: { collections: COLLECTIONS, keys: { items: [{ key: 'city' }], hasMore: false } } });
    await comp.ngOnInit();
    await flush();
    comp.toggleCollection('api');          // only Files: the suggestions of Files are read
    await flush();
    const before = suggestionGets(http.requests).length;
    comp.toggleCollection('minio');        // nothing selected
    expect(comp.suggestionCollections).toEqual([]);
    expect(await comp.preloadedKeys).toEqual({ items: [], hasMore: false });
    await flush();
    expect(comp.keysWithValuesNotSuggested.size).toBe(0);
    expect(suggestionGets(http.requests).length).toBe(before);
  });

  it('an older Query-Engine (no collections): a choice saved in this browser does not hide its suggestions', async () => {
    localStorage.setItem('qe.selectedCollections', JSON.stringify([]));
    const { comp, http } = create({ backend: { keys: { items: [{ key: 'city' }], hasMore: false } } });
    await comp.ngOnInit();
    await flush();
    expect(comp.suggestionCollections).toBeUndefined();
    expect(await comp.preloadedKeys).toEqual({ items: ['city'], hasMore: false });
    expect(http.requests.filter(r => r.url.endsWith('/api/keys')).at(-1).options.params.has('collections')).toBe(false);
  });
});

describe('link with the filters of an Advanced search (?key=...&value=...)', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));
  const queries = (requests: any[]) => requests.filter(r => r.method === 'POST' && r.url.endsWith('/api/query')).map(r => r.options.body);
  const SOURCE = 'https://api.example/data?from=2026-01-01&to=2026-02-01&q=a+b#top';

  it('the url-encoded value (encodeURIComponent) arrives as it is, and Apply Query searches it', async () => {
    const { comp, http } = create({ url: '/?key=source&value=' + encodeURIComponent(SOURCE) });
    comp.setMode('Query SQL');
    await comp.ngOnInit();
    expect(comp.mode).toBe('Advanced search');
    expect(comp.lines).toEqual([{ key: 'source', value: SOURCE, type: 'String' }]);
    comp.minioQuery(false);
    await flush();
    expect(JSON.stringify(queries(http.requests)[0])).toContain(JSON.stringify(SOURCE).slice(1, -1));
  });

  it('several filters: key and value repeated, paired in order; a missing value is empty', async () => {
    const { comp } = create({ url: '/?key=city&value=Rome&key=year&value=2026&key=name' });
    await comp.ngOnInit();
    expect(comp.lines).toEqual([
      { key: 'city', value: 'Rome', type: 'String' },
      { key: 'year', value: '2026', type: 'String' },
      { key: 'name', value: '', type: 'String' },
    ]);
  });

  it('a url not encoded is cut at its first "&" and its "+" become spaces: that is why it must be encoded', async () => {
    const { comp } = create({ url: '/?key=source&value=' + SOURCE });
    await comp.ngOnInit();
    expect(comp.lines[0].value).toBe('https://api.example/data?from=2026-01-01');
    const plus = create({ url: '/?key=q&value=a+b&key=r&value=a%2Bb' });
    await plus.comp.ngOnInit();
    expect(plus.comp.lines.map(l => l.value)).toEqual(['a b', 'a+b']);
  });

  it('no key in the address: the filters stay as they are', async () => {
    const { comp } = create({ url: '/?value=x' });
    await comp.ngOnInit();
    expect(comp.lines).toEqual([{ key: '', value: '' }]);
  });
});

describe('ready searches (config.json "presetSearches")', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));
  const queries = (requests: any[]) => requests.filter(r => r.method === 'POST' && r.url.endsWith('/api/query')).map(r => r.options.body);
  const presetSearches = [
    { label: 'Agrotour health', filters: [{ key: 'source', value: 'https://agrotour.eu/api/v1/health' }] },
    { label: 'Two filters', filters: [{ key: 'source', value: 'https://api.example/x?a=1&b=2' }, { key: 'year', value: 2026 }] },
  ];

  it('a button fills the filters (Advanced search) and Apply Query searches them', async () => {
    const { comp, http } = create({ settings: { presetSearches } });
    comp.setMode('Simple search');
    expect(comp.presetSearches.map(p => p.label)).toEqual(['Agrotour health', 'Two filters']);
    comp.applyPresetSearch(comp.presetSearches[1]);
    expect(comp.mode).toBe('Advanced search');
    expect(comp.lines).toEqual([
      { key: 'source', value: 'https://api.example/x?a=1&b=2', type: 'String' },
      { key: 'year', value: '2026', type: 'String' },
    ]);
    comp.minioQuery(false);
    await flush();
    expect(JSON.stringify(queries(http.requests)[0])).toContain('https://api.example/x?a=1&b=2');
  });

  it('every click starts from its own filters: the previous ones are replaced', () => {
    const { comp } = create({ settings: { presetSearches } });
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }, { key: 'x', value: 'y', type: 'String' }];
    comp.applyPresetSearch(comp.presetSearches[0]);
    expect(comp.lines).toEqual([{ key: 'source', value: 'https://agrotour.eu/api/v1/health', type: 'String' }]);
  });

  it('green while the filters are the ones of the button: no longer after a change', () => {
    const { comp } = create({ settings: { presetSearches } });
    const [first, second] = comp.presetSearches;
    expect(comp.isPresetActive(first)).toBe(false);
    comp.applyPresetSearch(second);
    expect([comp.isPresetActive(first), comp.isPresetActive(second)]).toEqual([false, true]);
    comp.onValuesChange('2027' as any, 1);
    expect(comp.isPresetActive(second)).toBe(false);
    comp.lines = [{ key: 'source', value: 'https://agrotour.eu/api/v1/health', type: 'String' }]; // same filters, typed
    expect(comp.isPresetActive(first)).toBe(true);
  });

  it('tooltip: the full name of the button, then a line per filter', () => {
    const { comp } = create({ settings: { presetSearches } });
    expect(comp.presetTitle(comp.presetSearches[1])).toBe('Two filters\nsource = https://api.example/x?a=1&b=2\nyear = 2026');
  });

  it('date ranges and Exists filters: read, filled in the form, green, in the tooltip', async () => {
    const { comp, http } = create({ settings: { presetSearches: [{ label: 'Created in January, with a city', filters: [
      { key: 'created', from: '2026-01-01', to: '2026-02-01' },
      { key: 'updated', from: '2026-03-01T10:00', utc: false },
      { key: 'city', exists: true },
      { key: 'empty range', from: '', to: null },                       // no bound: left out
    ] }] } });
    const [preset] = comp.presetSearches;
    expect(preset.filters).toEqual([
      { key: 'created', type: 'Date', from: '2026-01-01', to: '2026-02-01', utc: true },
      { key: 'updated', type: 'Date', from: '2026-03-01T10:00', utc: false },
      { key: 'city', type: 'Exists' },
    ]);
    comp.applyPresetSearch(preset);
    expect(comp.lines).toEqual([
      { key: 'created', value: '', type: 'Date', from: '2026-01-01T00:00', to: '2026-02-01T00:00', utc: true },
      { key: 'updated', value: '', type: 'Date', from: '2026-03-01T10:00', to: '', utc: false },
      { key: 'city', value: '', type: 'Exists' },
    ]);
    expect(comp.isPresetActive(preset)).toBe(true);
    expect(comp.presetTitle(preset)).toBe('Created in January, with a city\ncreated: 2026-01-01 → 2026-02-01 (UTC)\nupdated ≥ 2026-03-01T10:00\ncity: Field exists');
    comp.minioQuery(false);
    await flush();
    expect(queries(http.requests)[0].mongoQuery).toEqual({
      created: JSON.stringify({ $gte: '2026-01-01T00:00:00.000Z', $lt: '2026-02-01T00:00:00.000Z' }),
      updated: JSON.stringify({ $gte: new Date('2026-03-01T10:00').toISOString() }),
      city: JSON.stringify({ $exists: true }),
    });
    comp.lines[0].utc = false;
    expect(comp.isPresetActive(preset)).toBe(false);
  });

  it('result fields: read, filled in the form and sent, green only with them, in the tooltip; a button without them clears them', async () => {
    const source = { key: 'source', value: 'https://www.progettosmartera.com/api/v1/analyticsAppDownloads/' };
    const { comp, http } = create({ settings: { presetSearches: [
      { label: 'Downloads (Bulgaria)', filters: [source], fields: { mode: 'narrow', paths: ['apps.bulgaria'] } },
      { label: 'Downloads (Bosnia)', filters: [source], fields: { mode: 'extract', paths: ' apps.bosnia ' } },
      { label: 'Downloads', filters: [source], fields: { mode: 'project', paths: ['apps'] } },   // unknown mode: no fields
      { label: 'No paths', filters: [source], fields: { mode: 'select', paths: [' ', 3] } },
    ] } });
    const [bulgaria, bosnia, all, noPaths] = comp.presetSearches;
    expect([bulgaria.fields, bosnia.fields, all.fields, noPaths.fields])
      .toEqual([{ mode: 'narrow', paths: ['apps.bulgaria'] }, { mode: 'extract', paths: ['apps.bosnia'] }, undefined, undefined]);
    comp.applyPresetSearch(bulgaria);
    expect([comp.fieldsMode, comp.fieldsPaths]).toEqual(['narrow', 'apps.bulgaria']);
    expect([bulgaria, bosnia, all].map(p => comp.isPresetActive(p))).toEqual([true, false, false]);
    comp.minioQuery(false);
    await flush();
    expect(http.requests.filter(r => r.method === 'POST').pop()!.options.params.get('narrow')).toBe('apps.bulgaria');
    comp.applyPresetSearch(bosnia);
    expect([bulgaria, bosnia, all].map(p => comp.isPresetActive(p))).toEqual([false, true, false]);
    comp.fieldsPaths = 'apps.bosnia, x';
    expect(comp.isPresetActive(bosnia)).toBe(false);
    comp.applyPresetSearch(all);
    expect([comp.fieldsPaths, comp.isPresetActive(all)]).toEqual(['', true]);
    expect(comp.presetTitle(bulgaria)).toBe('Downloads (Bulgaria)\nsource = https://www.progettosmartera.com/api/v1/analyticsAppDownloads/\nResult fields narrow: apps.bulgaria');
  });

  it('groups: "group" on a search or a group holding its searches; in the order of their first search, the others last', () => {
    const f = [{ key: 'source', value: 'x' }];
    const { comp } = create({ settings: { presetSearchesLayout: 'cards', presetSearches: [
      { label: 'CH#2 observations', group: ' CH#2 ', filters: f },
      { label: 'Loose', filters: f },
      { group: 'Wisita', searches: [{ label: 'Bulgaria', filters: f }, { label: 'Bosnia', group: 'ignored', filters: f }, { label: 'no filters' }] },
      { label: 'CH#2 sensors', group: 'CH#2', filters: f },
      { group: '', searches: [{ label: 'Loose 2', filters: f }] },
    ] } });
    expect(comp.presetLayout).toBe('cards');
    expect(comp.presetSearches.map(p => [p.label, p.group])).toEqual([
      ['CH#2 observations', 'CH#2'], ['Loose', undefined], ['Bulgaria', 'Wisita'], ['Bosnia', 'Wisita'], ['CH#2 sensors', 'CH#2'], ['Loose 2', undefined],
    ]);
    expect(comp.presetGroups.map(g => [g.name, g.other, g.presets.map(p => p.label)])).toEqual([
      ['CH#2', false, ['CH#2 observations', 'CH#2 sensors']],
      ['Wisita', false, ['Bulgaria', 'Bosnia']],
      ['', true, ['Loose', 'Loose 2']],
    ]);
    expect(comp.groupLabel(comp.presetGroups[2])).toBe('Other searches');
  });

  it('layout: buttons by default or when unknown; a group opened at a time; a group with the search in the form', () => {
    const presetSearches = [{ label: 'A', group: 'G1', filters: [{ key: 'a', value: '1' }] }, { label: 'B', group: 'G2', filters: [{ key: 'b', value: '2' }] }];
    expect(create({ settings: { presetSearches } }).comp.presetLayout).toBe('buttons');
    expect(create({ settings: { presetSearches, presetSearchesLayout: 'tiles' } }).comp.presetLayout).toBe('buttons');
    const { comp } = create({ settings: { presetSearches, presetSearchesLayout: 'expand' } });
    expect(comp.presetLayout).toBe('expand');
    comp.toggleGroup(1);
    expect(comp.openGroup).toBe(1);
    comp.toggleGroup(0);
    expect(comp.openGroup).toBe(0);
    comp.toggleGroup(0);
    expect(comp.openGroup).toBeNull();
    comp.applyPresetSearch(comp.presetGroups[1].presets[0]);
    expect(comp.presetGroups.map(g => comp.isGroupActive(g))).toEqual([false, true]);
  });

  it('layout chosen by the user: logged in only, remembered in this browser; the one of config.json not remembered', async () => {
    localStorage.removeItem(QueryEngineComponent.PRESET_LAYOUT_STORAGE_KEY);
    const presetSearches = [{ label: 'A', group: 'G1', filters: [{ key: 'a', value: '1' }] }];
    const anonymous = create({ settings: { presetSearches, presetSearchesLayout: 'cards' }, loggedIn: false });
    await anonymous.comp.ngOnInit();
    anonymous.comp.setPresetLayout('expand'); // no switch without login: ignored
    expect([anonymous.comp.loggedIn, anonymous.comp.presetLayout, localStorage.getItem(QueryEngineComponent.PRESET_LAYOUT_STORAGE_KEY)]).toEqual([false, 'cards', null]);

    const { comp } = create({ settings: { presetSearches, presetSearchesLayout: 'cards' }, loggedIn: true });
    await comp.ngOnInit();
    comp.toggleGroup(0);
    comp.setPresetLayout('expand');
    expect([comp.loggedIn, comp.presetLayout, comp.openGroup, localStorage.getItem(QueryEngineComponent.PRESET_LAYOUT_STORAGE_KEY)]).toEqual([true, 'expand', null, 'expand']);
    // a new page, logged in: the choice; logged out: config.json
    const again = create({ settings: { presetSearches, presetSearchesLayout: 'cards' }, loggedIn: true });
    await again.comp.ngOnInit();
    expect(again.comp.presetLayout).toBe('expand');
    const out = create({ settings: { presetSearches, presetSearchesLayout: 'cards' }, loggedIn: false });
    await out.comp.ngOnInit();
    expect(out.comp.presetLayout).toBe('cards');
    // the layout of config.json chosen again: forgotten (config.json decides again)
    comp.setPresetLayout('cards');
    expect([comp.presetLayout, localStorage.getItem(QueryEngineComponent.PRESET_LAYOUT_STORAGE_KEY)]).toEqual(['cards', null]);
    localStorage.setItem(QueryEngineComponent.PRESET_LAYOUT_STORAGE_KEY, 'tiles'); // unknown: config.json
    const unknown = create({ settings: { presetSearches, presetSearchesLayout: 'groups' }, loggedIn: true });
    await unknown.comp.ngOnInit();
    expect(unknown.comp.presetLayout).toBe('groups');
    localStorage.removeItem(QueryEngineComponent.PRESET_LAYOUT_STORAGE_KEY);
  });

  it('none configured, or not a list: no buttons; entries without a label or a key left out', () => {
    expect(create().comp.presetSearches).toEqual([]);
    expect(create({ settings: { presetSearches: { label: 'x' } } }).comp.presetSearches).toEqual([]);
    const { comp } = create({ settings: { presetSearches: [
      { filters: [{ key: 'a', value: '1' }] },                          // no label
      { label: 'no filters' },
      { label: 'empty key', filters: [{ key: '', value: '1' }] },
      { label: '  ok  ', filters: [{ key: '', value: 'x' }, { key: 'k' }, null] },
    ] } });
    expect(comp.presetSearches).toEqual([{ label: 'ok', filters: [{ key: 'k', type: 'String', value: '' }] }]);
  });
});

describe('unwrap (Advanced search)', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));
  const queryParams = (requests: any[]) => requests.filter(r => r.method === 'POST' && r.url.endsWith('/api/query'))
    .map(r => [r.options.params.get('unwrap'), r.options.params.get('unwrapOnlyArrayOfObjects')]);

  it('unwrap=true (and unwrapOnlyArrayOfObjects=true) in the query string, "Load more results" included', async () => {
    const { comp, http } = create({ backend: { query: (_f, body) => ({ results: [], hasMore: body.page.skip === 0, next: { api: 50 } }) } });
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.minioQuery(false);
    await flush();
    comp.toggleUnwrap();
    comp.minioQuery(false);
    await flush();
    comp.toggleUnwrapOnlyArrayOfObjects();
    comp.minioQuery(false);
    await flush();
    comp.toggleUnwrap(); // off: the second option is not sent either
    comp.loadMoreResults(); // the next page of the query on screen: with its options
    await flush();
    expect(queryParams(http.requests)).toEqual([[null, null], ['true', null], ['true', 'true'], ['true', 'true']]);
    comp.minioQuery(false);
    await flush();
    expect(queryParams(http.requests).pop()).toEqual([null, null]);
  });

  it('only in Advanced search; the generated snippet has it too', () => {
    const { comp } = create();
    comp.toggleUnwrap();
    expect(comp.unwrapOptions).toEqual({ unwrap: true, onlyArrayOfObjects: false });
    comp.setMode('Query SQL');
    expect(comp.unwrapOptions).toBeUndefined();
    comp.setMode('Advanced search');
    comp.snippetLang = 'curl';
    comp.refreshSnippet();
    expect(comp.snippetCode).toContain('unwrap=true');
  });

  it('an unwrapped result: named after its document and its array, without the MinIO metadata of the document', async () => {
    const { comp } = create({ backend: { query: () => [
      { city: 'Rome', unWrappedFrom: 'json', '../name': 'public-a.json', '../record': { bucketName: 'public-data' }, _collection: 'minio' },
      { value: 'Lovech', unWrappedFrom: 'dimensions', '../_id': 'd1' },
    ] } });
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.minioQuery(false);
    await flush();
    expect(comp.extractedElements.map(e => e.name)).toEqual(['public-a.json › json', 'd1 › dimensions']);
    expect(comp.extractedElements[0].element).toEqual({ city: 'Rome', unWrappedFrom: 'json', '../name': 'public-a.json' });
  });

  it('unwrapPath: sent (trimmed) only with unwrap on', async () => {
    const { comp, http } = create({ backend: { query: () => [] } });
    comp.unwrapPath = ' data.items ';
    comp.minioQuery(true);
    await flush();
    comp.toggleUnwrap();
    comp.minioQuery(true);
    await flush();
    const paths = http.requests.filter(r => r.method === 'POST').map(r => r.options.params.get('unwrapPath'));
    expect(paths).toEqual([null, 'data.items']);
    expect(comp.unwrapOptions).toEqual({ unwrap: true, onlyArrayOfObjects: false, path: 'data.items' });
  });

  it('result fields: the mode and the paths (trimmed, comma-separated) sent with or without unwrap, "Load more results" included', async () => {
    const { comp, http } = create({ backend: { query: (_f, body) => ({ results: [], hasMore: body.page.skip === 0, next: { api: 50 } }) } });
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.fieldsPaths = ' b.c , ,b.e ';
    expect(comp.unwrapOptions).toEqual({ unwrap: false, fields: { mode: 'select', paths: ['b.c', 'b.e'] } });
    comp.minioQuery(false);
    await flush();
    comp.toggleUnwrap();
    comp.setFieldsMode('narrow');
    expect(comp.unwrapOptions).toEqual({ unwrap: true, onlyArrayOfObjects: false, fields: { mode: 'narrow', paths: ['b.c', 'b.e'] } });
    comp.minioQuery(false);
    await flush();
    comp.fieldsPaths = '';
    comp.loadMoreResults(); // the next page of the query on screen: with its options
    await flush();
    comp.minioQuery(false);
    await flush();
    const sent = http.requests.filter(r => r.method === 'POST' && r.url.endsWith('/api/query'))
      .map(r => [r.options.params.get('unwrap'), r.options.params.get('select'), r.options.params.get('narrow')]);
    expect(sent).toEqual([[null, 'b.c,b.e', null], ['true', null, 'b.c,b.e'], ['true', null, 'b.c,b.e'], ['true', null, null]]);
    comp.snippetLang = 'curl';
    comp.setFieldsMode('extract');
    comp.fieldsPaths = 'b.c';
    comp.refreshSnippet();
    expect(comp.snippetCode).toContain('extract=b.c');
    comp.setMode('Query SQL');
    expect(comp.unwrapOptions).toBeUndefined();
  });

  it('an extracted result: its value as it is, named after its document (onTopLevel), the array and the path', async () => {
    const { comp } = create({ backend: { query: () => [
      { value: [1, 2, 3], extractedFrom: 'b.c', onTopLevel: { source: 'https://api/x', datePolled: '2026-11-30' }, _collection: 'api' },
      { json: [1], extractedFrom: 'b', onTopLevel: { name: 'f.json' }, unWrappedFrom: 'json', _collection: 'minio' },
      { value: 1, extractedFrom: 'b.c', onTopLevel: {} },
    ] } });
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.minioQuery(false);
    await flush();
    expect(comp.extractedElements.map(e => e.name)).toEqual(['https://api/x › b.c', 'f.json › json › b', '? › b.c']);
    expect(comp.extractedElements[1].element).toEqual({ json: [1], extractedFrom: 'b', onTopLevel: { name: 'f.json' }, unWrappedFrom: 'json' });
  });

  it('a result unwrapped at a deeper level: named after the top of its document, its MinIO metadata left out', async () => {
    expect(QueryEngineComponent.unwrappedDocument({ a: 1, unWrappedFrom: 'x', '../k': 1, '../../name': 'doc', '../name': 'inner' }))
      .toEqual({ prefix: '../../', name: 'doc' });
    expect(QueryEngineComponent.unwrappedDocument({ value: 1, unWrappedFrom: 'x' })).toEqual({ prefix: '../', name: '?' });
    const { comp } = create({ backend: { query: () => [
      { v: 1, unWrappedFrom: 'data.items', '../k': 'kv', '../../name': 'f.json', '../../record': { bucketName: 'public-data' }, _collection: 'minio' },
    ] } });
    comp.minioQuery(true);
    await flush();
    expect(comp.extractedElements.map(e => e.name)).toEqual(['f.json › data.items']);
    expect(comp.extractedElements[0].element).toEqual({ v: 1, unWrappedFrom: 'data.items', '../k': 'kv', '../../name': 'f.json' });
  });

  it('"Load more results" with unwrap: skipRows from the nextRows of the previous page', async () => {
    const pages = [
      { results: [{ i: 0, unWrappedFrom: 'a' }], hasMore: true, next: { api: 0 }, nextRows: { api: 1 } },
      { results: [{ i: 1, unWrappedFrom: 'a' }], hasMore: true, next: { api: 1 }, nextRows: {} },
      { results: [{ i: 2, unWrappedFrom: 'a' }], hasMore: false },
    ];
    let n = 0;
    const { comp, http } = create({ backend: { query: () => pages[n++] } });
    comp.toggleUnwrap();
    comp.minioQuery(true);
    await flush();
    comp.loadMoreResults();
    await flush();
    comp.loadMoreResults();
    await flush();
    const sent = http.requests.filter(r => r.method === 'POST').map(r => r.options.body.page);
    expect(sent).toEqual([
      { limit: 50, skip: 0 },
      { limit: 50, skip: { api: 0 }, skipRows: { api: 1 } },
      { limit: 50, skip: { api: 1 } },
    ]);
    expect(comp.extractedElements.length).toBe(3);
  });
});

describe('record and Date filters (Advanced search)', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));
  const mongoQueries = (requests: any[]) => requests.filter(r => r.method === 'POST' && r.url.endsWith('/api/query'))
    .map(r => r.options.body.mongoQuery);

  it('record is data for API / Orion results (unwrapped too), the metadata of the file (left out) for MinIO files', async () => {
    const { comp } = create({ backend: { query: () => [
      { _id: 'p1', source: 'https://agrotour.example/search', data: [{ record: { created_at: '2026-11-16' } }] },
      { record: { created_at: '2026-11-16', name: 'Farm' }, unWrappedFrom: 'data', '../_id': 'p1', _collection: 'api' },
      { name: 'f.json', record: { bucketName: 'public-data', name: 'f.json' }, json: [{ a: 1 }], _collection: 'minio' },
    ] } });
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.minioQuery(false);
    await flush();
    const elements = comp.extractedElements.map(e => e.element);
    expect(elements[0].data[0].record).toEqual({ created_at: '2026-11-16' });
    expect(elements[1]).toEqual({ record: { created_at: '2026-11-16', name: 'Farm' }, unWrappedFrom: 'data', '../_id': 'p1' });
    expect(elements[2]).toEqual([{ a: 1 }]);
    expect(comp.extractedElements.map(e => e.name)).toEqual(['p1', 'p1 › data', 'f.json']);
    expect(QueryEngineComponent.isFileMetadata({ bucketName: 'x' })).toBe(true);
    expect(QueryEngineComponent.isFileMetadata({ created_at: 'x' })).toBe(false);
    expect(QueryEngineComponent.isFileMetadata(undefined)).toBe(false);
  });

  it('a Date filter sends only the bounds given (one is enough; the end excluded), as ISO strings; none: no filter', async () => {
    const { comp, http } = create({ backend: { query: () => [] } });
    comp.lines = [{ key: 'data.record.created_at', type: 'Date', from: '2026-11-16T00:00:00', to: '' }];
    comp.minioQuery(false);
    await flush();
    comp.lines = [{ key: 'data.record.created_at', type: 'Date', from: '2026-11-16T00:00:00', to: '2026-11-16T23:59:59' }];
    comp.minioQuery(false);
    await flush();
    comp.lines = [{ key: 'data.record.created_at', type: 'Date', from: '', to: '' }];
    comp.minioQuery(false);
    await flush();
    const iso = (local: string) => new Date(local).toISOString();
    expect(mongoQueries(http.requests)).toEqual([
      { 'data.record.created_at': JSON.stringify({ $gte: iso('2026-11-16T00:00:00') }) },
      { 'data.record.created_at': JSON.stringify({ $gte: iso('2026-11-16T00:00:00'), $lt: iso('2026-11-16T23:59:59') }) },
      {},
    ]);
    expect(QueryEngineComponent.isoDate('not a date')).toBeUndefined();
  });

  it('Exists: a key without a value, the documents that have the field ({ $exists: true }); without a key: no filter', async () => {
    const { comp, http } = create({ backend: { query: () => [] } });
    comp.lines = [{ key: 'city', value: 'ignored', type: 'Exists' }, { key: '', value: '', type: 'Exists' }, { key: 'kind', value: 'item', type: 'String' }];
    comp.minioQuery(false);
    await flush();
    expect(mongoQueries(http.requests).pop()).toEqual({ city: JSON.stringify({ $exists: true }), kind: 'item' });
    expect(comp.valueTypes).toEqual(['String', 'Number', 'One of', 'Not equal', 'Contains', 'Starts with', 'Date', 'Exists', 'Missing']);
  });

  it('UTC checked: the dates typed are UTC (a whole UTC day: from its midnight to the next one); unchecked: local time', async () => {
    const { comp, http } = create({ backend: { query: () => [] } });
    comp.lines = [{ key: 'data.record.created_at', type: 'Date', from: '2026-11-16T00:00', to: '2026-11-17T00:00', utc: true }];
    comp.minioQuery(false);
    await flush();
    expect(mongoQueries(http.requests).pop()).toEqual(
      { 'data.record.created_at': JSON.stringify({ $gte: '2026-11-16T00:00:00.000Z', $lt: '2026-11-17T00:00:00.000Z' }) });
    expect(QueryEngineComponent.isoDate('2026-11-16T11:00:00', true)).toBe('2026-11-16T11:00:00.000Z');
    expect(QueryEngineComponent.isoDate('2026-11-16T11:00:00')).toBe(new Date('2026-11-16T11:00:00').toISOString());
    expect(QueryEngineComponent.isoDate('2026-11-16T11:00:00+01:00', true)).toBe('2026-11-16T10:00:00.000Z');
  });
});

describe('notices of config.json for the mode', () => {
  it('the notices of the mode on screen (none configured: none)', () => {
    const notices = { simpleSearch: ['S'], advancedSearch: ['A1', { text: { en: 'A2' } }], sqlQuery: [], global: ['G'] };
    const { comp } = create({ settings: { notices } });
    comp.setMode('Advanced search');
    expect(comp.modeNotices.map(n => n.text)).toEqual(['A1', 'A2']);
    comp.setMode('Simple search');
    expect(comp.modeNotices.map(n => n.text)).toEqual(['S']);
    comp.setMode('Query SQL');
    expect(comp.modeNotices).toEqual([]);
    comp.setMode('Query GraphQL');
    expect(comp.modeNotices).toEqual([]);
    expect(create().comp.modeNotices).toEqual([]);
  });
});

describe('Advanced search output: sort of the documents, aggregations instead of them', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));
  const queries = (requests: any[]) => requests.filter(r => r.method === 'POST' && r.url.endsWith('/api/query')).map(r => r.options.body);
  const COLLECTIONS = { collections: [{ id: 'api' }, { id: 'orion' }], aggregations: ['count', 'distinct', 'stats', 'pipeline', 'unknown'] };

  it('offered only by a Query-Engine that lists its aggregations (GET /api/collections "aggregations")', async () => {
    const { comp, api } = create({ backend: { collections: COLLECTIONS } });
    await comp.ngOnInit();
    await flush();
    expect(api.aggregationTypes).toEqual(['count', 'distinct', 'stats', 'pipeline']);
    expect(comp.outputs).toEqual(['documents', 'count', 'distinct', 'stats', 'pipeline']);
    const older = create({ backend: { collections: { collections: COLLECTIONS.collections } } });
    await older.comp.ngOnInit();
    await flush();
    expect(older.comp.outputs).toEqual([]);
    older.comp.output = 'count';
    older.comp.sortText = 'value';
    expect(older.comp.aggregating).toBe(false);
    expect(older.comp.advancedRequest).toEqual({}); // nothing sent to an older Query-Engine
  });

  it('the sort of the documents: "-" before or desc after for descending; kept by "Load more results"', async () => {
    const { comp, http, api } = create({ backend: { query: (_f, body) => ({ results: [{ name: 'a' }], hasMore: body.page.skip === 0 }) } });
    api.aggregationTypes = ['count'];
    comp.sortText = '-dimensions.time, value, source desc, ,';
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.minioQuery(false);
    await flush();
    comp.sortText = '';
    comp.loadMoreResults();
    await flush();
    const sort = [{ field: 'dimensions.time', order: 'desc' }, { field: 'value', order: 'asc' }, { field: 'source', order: 'desc' }];
    expect(queries(http.requests)).toEqual([
      { mongoQuery: { city: 'Rome' }, page: { limit: 50, skip: 0 }, sort },
      { mongoQuery: { city: 'Rome' }, page: { limit: 50, skip: 50 }, sort },
    ]);
  });

  it('count: no page, no unwrap, no fields; one card with the total and the count of each collection', async () => {
    const { comp, http, api } = create({ backend: { query: () => ({ type: 'count', total: 7, collections: { api: 2, orion: 5 } }) } });
    api.aggregationTypes = ['count', 'distinct', 'stats'];
    comp.toggleUnwrap();
    comp.fieldsPaths = 'b.c';
    comp.sortText = 'value';
    comp.setOutput('count');
    comp.lines = [{ key: 'city', value: 'Rome', type: 'String' }];
    comp.minioQuery(false);
    await flush();
    const [request] = http.requests.filter(r => r.method === 'POST');
    expect(request.options.body).toEqual({ mongoQuery: { city: 'Rome' }, aggregate: { type: 'count' } });
    expect(request.options.params.get('unwrap')).toBeNull();
    expect(request.options.params.get('select')).toBeNull();
    expect(comp.extractedElements).toEqual([{ name: 'Aggregate result count', element: { total: 7, Sources: 2, Datapoints: 5 } }]);
    expect(comp.hasMoreResults).toBe(false);
  });

  it('distinct: the field needed; its values as one table; more values: a warning', async () => {
    const { comp, http, api, toast } = create({ backend: { query: () => ({ type: 'distinct', field: 'dimensions.geo', values: [{ value: 'IT', count: 3 }], hasMore: true }) } });
    api.aggregationTypes = ['count', 'distinct'];
    comp.setOutput('distinct');
    comp.minioQuery(true);
    expect(queries(http.requests)).toEqual([]); // no field: nothing sent
    expect(toast.show).toHaveBeenCalledTimes(1);
    comp.distinctField = ' dimensions.geo ';
    comp.setDistinctSort('value');
    comp.aggregateLimit = 20;
    comp.minioQuery(true);
    await flush();
    expect(queries(http.requests)).toEqual([{ mongoQuery: {}, aggregate: { type: 'distinct', field: 'dimensions.geo', sort: 'value', limit: 20 } }]);
    expect(comp.extractedElements).toEqual([{ name: 'Aggregate result distinct', element: [{ value: 'IT', count: 3 }] }]);
    expect(toast.show).toHaveBeenCalledTimes(2); // hasMore
  });

  it('stats: group by, measures op(field), sort by count / a field / a measure', async () => {
    const groups = [{ 'dimensions.geo': 'IT', count: 2, 'avg(value)': 1.5 }];
    const { comp, http, api } = create({ backend: { query: () => ({ type: 'stats', by: ['dimensions.geo'], groups, hasMore: false }) } });
    api.aggregationTypes = ['stats'];
    comp.setOutput('stats');
    comp.statsBy = 'dimensions.geo, dimensions.time';
    comp.statsMeasures = 'count, AVG( value ), max(value)';
    expect(comp.statsSortOptions).toEqual(['count', 'dimensions.geo', 'dimensions.time', 'avg(value)', 'max(value)']);
    comp.statsSortBy = 'avg(value)';
    comp.setStatsOrder('asc');
    comp.minioQuery(false);
    await flush();
    expect(queries(http.requests)[0].aggregate).toEqual({
      type: 'stats', by: ['dimensions.geo', 'dimensions.time'], measures: [{ op: 'avg', field: 'value' }, { op: 'max', field: 'value' }],
      sort: { by: 'avg(value)', order: 'asc' }
    });
    expect(comp.extractedElements).toEqual([{ name: 'Aggregate result stats', element: groups }]);
    comp.statsMeasures = 'median(value)';
    expect(comp.advancedRequest.error).toBe('Aggregate measure invalid');
    comp.statsMeasures = '';
    expect((comp.advancedRequest.options?.aggregate as any).sort).toEqual({ by: 'count', order: 'asc' }); // avg(value) gone
  });

  it('pipeline: a JSON list of stages; each result a card with its collection', async () => {
    const results = [{ _id: 'IT', total: 3, _collection: 'orion' }, { _id: { geo: 'FR' }, total: 1, _collection: 'orion' }, 5];
    const { comp, http, api } = create({ backend: { query: () => ({ type: 'pipeline', results, hasMore: false }) } });
    api.aggregationTypes = ['count', 'pipeline'];
    comp.setOutput('pipeline');
    comp.pipelineText = '{ "$group": {} }';
    expect(comp.advancedRequest.error).toBe('Aggregate pipeline not a list');
    comp.pipelineText = '[ { "$group": ';
    expect(comp.advancedRequest.error).toBe('Aggregate pipeline not JSON');
    comp.pipelineText = '[ { "$group": { "_id": "$dimensions.geo", "total": { "$sum": 1 } } } ]';
    comp.minioQuery(true);
    await flush();
    expect(queries(http.requests)).toEqual([{ mongoQuery: {}, aggregate: { type: 'pipeline', stages: [{ $group: { _id: '$dimensions.geo', total: { $sum: 1 } } }] } }]);
    expect(comp.extractedElements).toEqual([
      { name: 'IT', element: { _id: 'IT', total: 3 }, collection: 'Datapoints' },
      { name: '{"geo":"FR"}', element: { _id: { geo: 'FR' }, total: 1 }, collection: 'Datapoints' },
      { name: '#3', element: { value: 5 }, collection: undefined },
    ]);
  });

  it('the generated snippet has the aggregation (and no page)', () => {
    const { comp, api } = create();
    api.aggregationTypes = ['count'];
    comp.setMode('Advanced search');
    comp.setOutput('count');
    comp.snippetLang = 'curl';
    comp.refreshSnippet();
    expect(comp.snippetCode).toMatch(/"aggregate": \{\s*"type": "count"\s*\}/);
    expect(comp.snippetCode).not.toContain('"page"');
  });
});

describe('the other filters, at least one filter, same element (Advanced search)', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));
  const queries = (requests: any[]) => requests.filter(r => r.method === 'POST' && r.url.endsWith('/api/query')).map(r => r.options.body);

  it('Number, One of, Not equal, Contains, Starts with, Missing: MongoDB operators as text; without a value: left out', async () => {
    const { comp, http } = create({ backend: { query: () => [] } });
    comp.lines = [
      { key: 'value', type: 'Number', min: '10', max: '' },
      { key: 'geo', type: 'One of', value: 'IT, FR , ,2020' },
      { key: 'status', type: 'Not equal', value: 'ok' },
      { key: 'code', type: 'Not equal', value: '500' },
      { key: 'name', type: 'Contains', value: 'a.b (1)' },
      { key: 'city', type: 'Starts with', value: 'Ro' },
      { key: 'tags', type: 'Missing', value: '' },
      { key: 'empty', type: 'Number', min: '', max: '' },
      { key: 'none', type: 'One of', value: ' , ' },
      { key: 'blank', type: 'Contains', value: '' },
    ];
    comp.minioQuery(false);
    await flush();
    expect(queries(http.requests)[0].mongoQuery).toEqual({
      value: JSON.stringify({ $gte: 10 }),
      geo: JSON.stringify({ $in: ['IT', 'FR', '2020', 2020] }),
      status: JSON.stringify({ $ne: 'ok' }),
      code: JSON.stringify({ $nin: ['500', 500] }),
      name: JSON.stringify({ $regex: 'a\\.b \\(1\\)', $options: 'i' }),
      city: JSON.stringify({ $regex: '^Ro', $options: 'i' }),
      tags: JSON.stringify({ $exists: false }),
    });
  });

  it('String: an empty line, or a key without a value, is no filter (it used to send { "": "" } and find nothing)', async () => {
    const { comp, http } = create({ backend: { query: () => [] } });
    comp.lines = [{ key: '', value: '' }, { key: 'country', value: '', type: 'String' }, { key: 'geo', value: 'IT', type: 'String' }];
    comp.minioQuery(false);
    await flush();
    expect(queries(http.requests)[0].mongoQuery).toEqual({ geo: 'IT' });
  });

  it('at least one filter and same element: sent only to a Query-Engine that has them', async () => {
    const { comp, http, api } = create({ backend: { query: () => ({ results: [], hasMore: false }) } });
    comp.lines = [{ key: 'data.status', value: 'error', type: 'String' }];
    comp.setMatchAny(true);
    comp.sameElement = ' data ';
    comp.minioQuery(false);
    await flush();
    expect(queries(http.requests)[0]).toEqual({ mongoQuery: { 'data.status': 'error' }, page: { limit: 50, skip: 0 } });
    api.aggregationTypes = ['count', 'distinct', 'stats', 'fields', 'sample'];
    expect(comp.supportsFilterOptions).toBe(true);
    comp.minioQuery(false);
    await flush();
    expect(queries(http.requests)[1]).toEqual({ mongoQuery: { 'data.status': 'error' }, page: { limit: 50, skip: 0 }, match: 'any', sameElement: 'data' });
    comp.setOutput('count');
    comp.minioQuery(false);
    await flush();
    expect(queries(http.requests)[2]).toEqual({ mongoQuery: { 'data.status': 'error' }, aggregate: { type: 'count' }, match: 'any', sameElement: 'data' });
  });

  it('stats by period: the time zone of the browser; stdDev and distinct measures', () => {
    const { comp, api } = create();
    api.aggregationTypes = ['stats'];
    comp.setOutput('stats');
    comp.statsBy = 'created:month, geo';
    comp.statsMeasures = 'stddev(value), DISTINCT(geo)';
    const aggregate: any = comp.advancedRequest.options?.aggregate;
    expect(aggregate.by).toEqual(['created:month', 'geo']);
    expect(aggregate.measures).toEqual([{ op: 'stdDev', field: 'value' }, { op: 'distinct', field: 'geo' }]);
    expect(aggregate.timezone).toBe(Intl.DateTimeFormat().resolvedOptions().timeZone);
    expect(comp.statsSortOptions).toEqual(['count', 'created:month', 'geo', 'stdDev(value)', 'distinct(geo)']);
    comp.statsBy = 'geo';
    expect((comp.advancedRequest.options?.aggregate as any).timezone).toBeUndefined();
  });

  it('fields: one table (types as text), a warning when sampled; sample: documents as the list', async () => {
    const fields = { type: 'fields', documents: 2, sampled: true, fields: [{ path: 'name', count: 2, types: { string: 1, number: 1 } }], hasMore: false };
    const sample = { type: 'sample', results: [{ name: 'a', _collection: 'api' }, { name: 'b', _collection: 'orion' }] };
    let answer: any = fields;
    const { comp, http, api, toast } = create({ backend: { query: () => answer } });
    api.aggregationTypes = ['fields', 'sample'];
    comp.setOutput('fields');
    comp.fieldsDocuments = 2;
    comp.aggregateLimit = 10;
    comp.minioQuery(true);
    await flush();
    expect(queries(http.requests)[0].aggregate).toEqual({ type: 'fields', documents: 2, limit: 10 });
    expect(comp.extractedElements).toEqual([{ name: 'Aggregate result fields', element: [{ path: 'name', count: 2, types: 'string 1, number 1' }] }]);
    expect(toast.show).toHaveBeenCalledTimes(1);
    answer = sample;
    comp.setOutput('sample');
    comp.sampleSize = 2;
    comp.minioQuery(true);
    await flush();
    expect(queries(http.requests)[1].aggregate).toEqual({ type: 'sample', size: 2 });
    expect(comp.extractedElements.map(e => [e.name, e.collection])).toEqual([['a', 'Sources'], ['b', 'Datapoints']]);
    expect(comp.hasMoreResults).toBe(false);
  });

  it('ready searches: the new filters, "result", "match", "sameElement"; the button active only with the same output', () => {
    const presets = QueryEngineComponent.readPresetSearches([
      {
        label: 'Errors per day', match: 'any', sameElement: 'data',
        filters: [{ key: 'value', min: 1, max: 9 }, { key: 'geo', in: ['IT', 'FR'] }, { key: 'status', not: 'ok' }, { key: 'name', contains: 'x' },
          { key: 'city', startsWith: 'Ro' }, { key: 'tags', exists: false }, { key: 'empty', min: '' }],
        result: { type: 'stats', by: ['created:day'], measures: [{ op: 'avg', field: 'value' }, 'max(value)'], sort: 'created:day', order: 'asc', limit: 30 },
      },
      { label: 'Sorted', filters: [{ key: 'a', value: '1' }], result: { type: 'documents', sort: ['-created', 'value'] } },
    ]);
    expect(presets[0].filters).toEqual([
      { key: 'value', type: 'Number', min: '1', max: '9' }, { key: 'geo', type: 'One of', value: 'IT, FR' },
      { key: 'status', type: 'Not equal', value: 'ok' }, { key: 'name', type: 'Contains', value: 'x' },
      { key: 'city', type: 'Starts with', value: 'Ro' }, { key: 'tags', type: 'Missing' },
    ]);
    expect(presets[0].result).toMatchObject({ output: 'stats', statsBy: 'created:day', statsMeasures: 'avg(value), max(value)', statsSortBy: 'created:day', statsOrder: 'asc', aggregateLimit: 30, matchAny: true, sameElement: 'data' });
    expect(presets[1].result).toMatchObject({ output: 'documents', sortText: '-created, value', matchAny: false });

    const { comp } = create();
    comp.applyPresetSearch(presets[0]);
    expect(comp.output).toBe('stats');
    expect(comp.matchAny).toBe(true);
    expect(comp.lines[0]).toMatchObject({ key: 'value', type: 'Number', min: '1', max: '9' });
    expect(comp.isPresetActive(presets[0])).toBe(true);
    comp.statsOrder = 'desc';
    expect(comp.isPresetActive(presets[0])).toBe(false);
    comp.applyPresetSearch(presets[1]); // without match: back to the defaults
    expect([comp.output, comp.sortText, comp.matchAny, comp.sameElement, comp.statsBy]).toEqual(['documents', '-created, value', false, '', '']);
    expect(comp.presetTitle(presets[0])).toContain('1 ≤ value ≤ 9');
  });

  it('ready searches with "collections": selected by the button (not remembered), the queries and suggestions follow', async () => {
    const presets = QueryEngineComponent.readPresetSearches([
      { label: 'Orion only', collections: ['orion'], filters: [{ key: 'survey', value: 'tps00001' }] },
      { label: 'Two', collections: 'minio, api,api', filters: [{ key: 'a', value: '1' }] },
      { group: 'Eurostat', collections: ['orion'], searches: [{ label: 'In group', filters: [{ key: 'b', value: '2' }] }, { label: 'Own', collections: ['api'], filters: [{ key: 'c', value: '3' }] }] },
      { label: 'Unknown', collections: ['nowhere'], filters: [{ key: 'd', value: '4' }] },
      { label: 'None', filters: [{ key: 'e', value: '5' }] },
    ]);
    expect(presets.map(p => p.collections)).toEqual([['orion'], ['minio', 'api'], ['orion'], ['api'], ['nowhere'], undefined]);

    const COLLECTIONS = { collections: [
    { id: 'api', advancedSearch: true, simpleSearch: true },
    { id: 'orion', advancedSearch: true, simpleSearch: false },
    { id: 'minio', advancedSearch: true, simpleSearch: true },
  ] };
    const { comp, http, toast } = create({ backend: { collections: COLLECTIONS, query: () => ({ results: [], hasMore: false, next: {} }) } });
    await comp.ngOnInit();
    await flush();
    expect(comp.selectedCollections).toEqual(['api', 'orion', 'minio']);
    comp.applyPresetSearch(presets[0]);
    expect(comp.selectedCollections).toEqual(['orion']);
    expect(localStorage.getItem('qe.selectedCollections')).toBeNull(); // not the user's choice
    expect(comp.isPresetActive(presets[0])).toBe(true);
    expect(comp.presetTitle(presets[0])).toContain('Search in: Datapoints');
    comp.minioQuery(false);
    await flush();
    expect(queries(http.requests).at(-1).collections).toEqual(['orion']);
    expect(http.requests.filter(r => r.url.endsWith('/api/keys')).at(-1).options.params.get('collections')).toBe('orion');

    comp.applyPresetSearch(presets[1]);
    expect(comp.selectedCollections).toEqual(['api', 'minio']); // in the order of the pills
    comp.toggleCollection('orion');
    expect(comp.isPresetActive(presets[1])).toBe(false); // another collection selected
    // none of its collections in the Query-Engine: the selection unchanged, a warning
    comp.applyPresetSearch(presets[4]);
    expect(comp.selectedCollections).toEqual(['api', 'orion', 'minio']);
    expect(toast.show).toHaveBeenCalled();
    // without collections: the selection as it is
    comp.applyPresetSearch(presets[5]);
    expect(comp.selectedCollections).toEqual(['api', 'orion', 'minio']);
    expect(comp.isPresetActive(presets[5])).toBe(true);
  });
});


describe('the AI search (fifth mode)', () => {
  const flush = () => new Promise(resolve => setTimeout(resolve));
  const ON = { enabled: true, server: { provider: 'openai', model: 'm' }, personalKeys: false, providers: [] };
  const queries = (requests: any[]) => requests.filter(r => r.method === 'POST' && r.url.endsWith('/api/query')).map(r => r.options.body);

  it('a mode only when the Query-Engine has it on, for a user who can use it', async () => {
    const off = create();
    await off.comp.ngOnInit();
    await flush();
    expect(off.comp.modes).toEqual(['Simple search', 'Advanced search', 'Query SQL', 'Query GraphQL']);

    const open = create({ backend: { ai: ON } });
    await open.comp.ngOnInit();
    await flush();
    expect(open.comp.modes.at(-1)).toBe('AI search'); // no login at all

    const anonymous = create({ backend: { ai: ON }, settings: { enableAuthentication: true }, loggedIn: false });
    await anonymous.comp.ngOnInit();
    await flush();
    expect(anonymous.comp.modes).not.toContain('AI search');

    const logged = create({ backend: { ai: ON }, settings: { enableAuthentication: true }, loggedIn: true });
    await logged.comp.ngOnInit();
    await flush();
    expect(logged.comp.modes).toContain('AI search');
  });

  it('a user who leaves while in the mode is taken to the Advanced search', async () => {
    const { comp } = create({ backend: { ai: ON } });
    await comp.ngOnInit();
    await flush();
    comp.setMode('AI search');
    comp.aiInfo = { ...ON, enabled: false };
    (comp as any).refreshModes();
    expect(comp.modes).not.toContain('AI search');
    expect(comp.mode).toBe('Advanced search');
  });

  it('the collections are those of "Search in", the same array until they change', async () => {
    const { comp } = create({ backend: { ai: ON, collections: { collections: [{ id: 'api', advancedSearch: true, simpleSearch: true }, { id: 'orion', advancedSearch: true, simpleSearch: false }] } } });
    await comp.ngOnInit();
    await flush();
    const first = comp.aiCollections;
    expect(first).toEqual(['api', 'orion']);
    expect(comp.aiCollections).toBe(first);
    comp.toggleCollection('api');
    expect(comp.aiCollections).toEqual(['orion']);
  });

  it('an Advanced search proposal fills the filters, the result fields and the collections like a ready search', async () => {
    const { comp, http, toast } = create({ backend: { ai: ON, collections: { collections: [{ id: 'api', advancedSearch: true, simpleSearch: true }, { id: 'orion', advancedSearch: true, simpleSearch: false }] }, query: () => ({ results: [], hasMore: false, next: {} }) } });
    await comp.ngOnInit();
    await flush();
    comp.setMode('AI search');
    const query: any = { mode: 'advanced', search: { label: 'IT', filters: [{ key: 'dimensions.geo', value: 'IT' }, { key: 'value', min: 10 }, { key: 'kind', exists: false }], fields: { mode: 'select', paths: ['value'] }, collections: ['orion'] } };
    comp.applyAiQuery({ query, run: false });
    expect(comp.mode).toBe('Advanced search');
    expect(comp.lines).toEqual([
      { key: 'dimensions.geo', value: 'IT', type: 'String' },
      { key: 'value', value: '', type: 'Number', min: '10', max: '' },
      { key: 'kind', value: '', type: 'Missing' },
    ]);
    expect(comp.fieldsPaths).toBe('value');
    expect(comp.selectedCollections).toEqual(['orion']);
    expect(toast.show).toHaveBeenCalled(); // "check it and press Apply Query"
    expect(queries(http.requests)).toEqual([]); // nothing searched
    // and with run: the search starts
    comp.applyAiQuery({ query, run: true });
    await flush();
    expect(queries(http.requests)).toHaveLength(1);
    expect(queries(http.requests)[0].collections).toEqual(['orion']);
  });

  it('a result of an aggregation of the proposal is set as in a ready search', () => {
    const { comp } = create({ backend: { ai: ON } });
    comp.applyAiQuery({ query: { mode: 'advanced', search: { label: 'x', filters: [{ key: 'a', value: '1' }], result: { type: 'distinct', field: 'dimensions.geo', sort: 'value', limit: 5 }, match: 'any' } }, run: false });
    expect(comp.output).toBe('distinct');
    expect(comp.distinctField).toBe('dimensions.geo');
    expect(comp.distinctSort).toBe('value');
    expect(comp.matchAny).toBe(true);
  });

  it('simple, SQL and GraphQL proposals go in their own form', () => {
    const { comp } = create({ backend: { ai: ON } });
    comp.applyAiQuery({ query: { mode: 'simple', text: 'bike lane' }, run: false });
    expect([comp.mode, comp.value]).toEqual(['Simple search', 'bike lane']);
    comp.applyAiQuery({ query: { mode: 'sql', sql: 'SELECT * FROM sources' }, run: false });
    expect([comp.mode, comp.sqlQuery]).toEqual(['Query SQL', 'SELECT * FROM sources']);
    comp.applyAiQuery({ query: { mode: 'graphql', query: '{ surveys }' }, run: false });
    expect([comp.mode, comp.graphqlText]).toEqual(['Query GraphQL', '{ surveys }']);
  });

  it('a proposal that is not a search of the form is not applied', () => {
    const { comp, toast } = create();
    comp.setMode('Query SQL');
    comp.applyAiQuery({ query: { mode: 'advanced', search: { label: 'x', filters: [] } }, run: false });
    expect(comp.mode).toBe('Query SQL');
    expect(toast.show).toHaveBeenCalled();
  });

  it('the proposal in words: the filters as the ready searches show them', () => {
    const { comp } = create({ backend: {}, translation: { instant: (key: string) => key } });
    const lines = comp.describeAiQuery({ mode: 'advanced', search: { label: 'x', filters: [{ key: 'a.b', value: 'IT' }, { key: 'n', min: 1, max: 5 }, { key: 'c', exists: true }] } });
    expect(lines).toEqual(['a.b = IT', '1 ≤ n ≤ 5', 'c: Field exists']);
    expect(comp.describeAiQuery({ mode: 'simple', text: 'bike' })).toEqual(['bike']);
    expect(comp.describeAiQuery({ mode: 'sql', sql: 'SELECT 1' })).toEqual([]);
  });
});
