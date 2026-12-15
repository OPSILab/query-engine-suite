import { describe, expect, it, beforeEach } from 'vitest';
import { firstValueFrom, of, throwError } from 'rxjs';
import { HttpHeaders, HttpParams, HttpResponse } from '@angular/common/http';
import { BeopenAPIService, QueryWarning, definedHeaders, parseQueryWarnings } from './be-open.service';

// Minimal HttpClient: records calls, answers `response` (request(): as an HttpResponse with `responseHeaders`)
function fakeHttp(response: any = [], responseHeaders: Record<string, string> = {}) {
  const calls: { method: string; url: string; options?: any }[] = [];
  return {
    calls,
    request: (method: string, url: string, options: any) => {
      calls.push({ method, url, options });
      return of(new HttpResponse({ body: response, headers: new HttpHeaders(responseHeaders) }));
    },
    get: (url: string) => { calls.push({ method: 'GET', url }); return typeof response === 'function' ? response(url) : of(response); },
  };
}

function fakeConfig(settings: any) {
  return {
    getSettings: (key?: string, defaultValue?: any) => {
      if (!key) return settings;
      if (settings[key] !== undefined) return settings[key];
      if (defaultValue !== undefined) return defaultValue;
      throw new Error('No setting ' + key);
    },
  };
}

function service(settings: any = { beopenApiBaseUrl: 'http://be', queryEngineBaseUrl: 'http://qe' }, response?: any, responseHeaders?: Record<string, string>) {
  const http = fakeHttp(response, responseHeaders);
  return { http, api: new BeopenAPIService(http as any, fakeConfig(settings) as any) };
}

describe('definedHeaders', () => {
  it('drops undefined/null, stringifies the rest', () => {
    expect(definedHeaders({ visibility: undefined, a: null, b: 0, c: 'x' })).toEqual({ b: '0', c: 'x' });
  });
});

describe('endpoints from config', () => {
  it('userInfoBaseUrl, else beopenApiBaseUrl (its old name), else none: the base of /api/user', () => {
    expect(service({ userInfoBaseUrl: 'http://users', beopenApiBaseUrl: 'http://be', queryEngineBaseUrl: 'http://qe' }).api.userInfoBaseUrl).toBe('http://users');
    expect(service({ beopenApiBaseUrl: 'http://be', queryEngineBaseUrl: 'http://qe' }).api.userInfoBaseUrl).toBe('http://be');
    expect(service({ queryEngineBaseUrl: 'http://qe' }).api.userInfoBaseUrl).toBe('');
    // userInfoBaseUrl is not the Query-Engine
    expect(service({ userInfoBaseUrl: 'http://users' }).api.queryEngineBaseUrl).toBeUndefined();
  });

  it('queryEngineBaseUrl, falling back to beopenApiBaseUrl; graphqlUrl overrides /graphql', () => {
    expect(service().api.graphqlEndpoint).toBe('http://qe/graphql');
    expect(service({ beopenApiBaseUrl: 'http://be' }).api.queryEngineBaseUrl).toBe('http://be');
    expect(service({ beopenApiBaseUrl: 'http://be', graphqlUrl: 'http://gw/gql' }).api.graphqlEndpoint).toBe('http://gw/gql');
  });
});

describe('buildQueryRequest', () => {
  let api: BeopenAPIService;
  beforeEach(() => ({ api } = service()));

  it('Advanced search: POST with mongoQuery in the body only, the file type (format) in the query string', () => {
    expect(api.buildQueryRequest('Advanced search', '', { city: 'Rome', n: 3, empty: null }, '', 'public', 'JSON')).toEqual({
      method: 'POST',
      url: 'http://qe/api/query',
      params: { format: 'JSON' },
      headers: { visibility: 'public' },
      body: { mongoQuery: { city: 'Rome', n: 3, empty: null } },
    });
  });

  it('Advanced search with a page: { mongoQuery, page } in the body', () => {
    expect(api.buildQueryRequest('Advanced search', '', { city: 'Rome' }, '', 'public', 'JSON', { limit: 50, skip: 100 })!.body)
      .toEqual({ mongoQuery: { city: 'Rome' }, page: { limit: 50, skip: 100 } });
  });

  it('Advanced search without a format: no format param', () => {
    expect(api.buildQueryRequest('Advanced search', '', {}, '', 'private', undefined)!.params).toEqual({});
  });

  it('Query SQL: POST with the query', () => {
    expect(api.buildQueryRequest('Query SQL', '', {}, 'SELECT 1', 'shared', 'CSV')).toEqual({
      method: 'POST', url: 'http://qe/api/query', params: {}, headers: { visibility: 'shared' }, body: { query: 'SELECT 1' },
    });
  });

  it('Simple search: GET with value and isRawQuery', () => {
    expect(api.buildQueryRequest('Simple search', 'abc', {}, '', 'public', undefined)).toEqual({
      method: 'GET', url: 'http://qe/api/query', params: { value: 'abc' }, headers: { visibility: 'public', isRawQuery: 'yes' },
    });
  });

  it('unknown mode: undefined (and minioQuery sends nothing)', () => {
    const { http, api: a } = service();
    expect(a.buildQueryRequest('Query GraphQL', '', {}, '', 'public', undefined)).toBeUndefined();
    expect(a.minioQuery('Query GraphQL', '', {}, '', 'public', undefined)).toBeUndefined();
    expect(http.calls).toEqual([]);
  });
});

describe('sending', () => {
  it('minioQuery sends exactly the built request; undefined headers are not sent', () => {
    const { http, api } = service();
    api.minioQuery('Advanced search', '', { k: 'v' }, '', undefined as any, 'JSON').subscribe();
    const [call] = http.calls;
    expect(call.method).toBe('POST');
    expect(call.url).toBe('http://qe/api/query');
    expect(call.options.body).toEqual({ mongoQuery: { k: 'v' } });
    expect(call.options.params).toBeInstanceOf(HttpParams);
    expect(call.options.params.toString()).toBe('format=JSON');
    expect(call.options.headers).toBeInstanceOf(HttpHeaders);
    expect(call.options.headers.has('visibility')).toBe(false);
  });

  it('graphqlQuery posts { query } to the GraphQL endpoint with the visibility header', () => {
    const { http, api } = service();
    expect(api.buildGraphqlRequest('{ sources { id } }', 'private')).toEqual({
      method: 'POST', url: 'http://qe/graphql', params: {}, headers: { visibility: 'private' }, body: { query: '{ sources { id } }' },
    });
    api.graphqlQuery('{ sources { id } }', 'private').subscribe();
    expect(http.calls[0].options.headers.get('visibility')).toBe('private');
    expect(http.calls[0].options.body).toEqual({ query: '{ sources { id } }' });
  });
});

describe('suggestions', () => {
  // records the params of every GET; answers `answer(url, params)`
  function suggestionsService(answer: (url: string, params: any) => any, settings: any = {}) {
    const gets: { url: string; params: Record<string, string | null> }[] = [];
    const http = {
      get: (url: string, options: any) => {
        const params = Object.fromEntries((options?.params?.keys() ?? []).map((k: string) => [k, options.params.get(k)]));
        gets.push({ url, params });
        return of(answer(url, params));
      },
    };
    return { gets, api: new BeopenAPIService(http as any, fakeConfig({ beopenApiBaseUrl: 'http://be', queryEngineBaseUrl: 'http://qe', ...settings }) as any) };
  }

  it('one page: prefix, limit and skip as params (the text is sent as it is, the backend escapes it)', async () => {
    const { gets, api } = suggestionsService(() => ({ items: [{ key: 'a[b' }, { key: 'a[c' }], hasMore: true }));
    expect(await api.getKeys('a[', 200)).toEqual({ items: ['a[b', 'a[c'], hasMore: true });
    expect(gets[0]).toEqual({ url: 'http://qe/api/keys', params: { key: 'a[', limit: '100', skip: '200' } });
  });

  it('config.json suggestionsPageSize: the default page size', async () => {
    const { gets, api } = suggestionsService(() => ({ items: [], hasMore: false }), { suggestionsPageSize: 30 });
    await api.getKeys('c');
    await api.getEntries('k', 'v');
    expect(gets.map(g => g.params['limit'])).toEqual(['30', '30']);
  });

  it('values and entries; exact key / value', async () => {
    const { gets, api } = suggestionsService(url => url.endsWith('/values')
      ? { items: [{ value: 'Rome' }], hasMore: false }
      : { items: [{ key: 'source', value: 'https://a' }], hasMore: false });
    expect(await api.getValues('Ro')).toEqual({ items: ['Rome'], hasMore: false });
    expect(await api.getEntries('source', 'h', 0, 50, { key: true })).toEqual({ items: [{ key: 'source', value: 'https://a' }], hasMore: false });
    expect(gets[1].params).toEqual({ key: 'source', value: 'h', exactKey: 'true', limit: '50', skip: '0' });
  });

  it('a Query-Engine without pages: the list, and the "too many" message as hasMore', async () => {
    const old = suggestionsService(() => [{ key: 'a' }, { key: 'b' }]);
    expect(await old.api.getKeys()).toEqual({ items: ['a', 'b'], hasMore: false });
    const tooMany = suggestionsService(() => ['Too many suggestions. Type some characters in order to reduce them']);
    expect(await tooMany.api.getKeys()).toEqual({ items: [], hasMore: true });
  });
});

describe('query warnings (Simple search)', () => {
  const warnings: QueryWarning[] = [
    { kind: 'config', code: 'ORION_DISABLED', message: 'Orion sources are not searched' },
    { kind: 'runtime', code: 'API_ERROR', source: 'Città', message: 'API "Città" could not be searched' },
  ];
  const header = encodeURIComponent(JSON.stringify(warnings));

  it('parseQueryWarnings: URI-encoded JSON array; anything else is no warning', () => {
    expect(parseQueryWarnings(header)).toEqual(warnings);
    for (const bad of [null, undefined, '', '%E0%A4%A', 'not json', encodeURIComponent('{"code":"X"}'), encodeURIComponent('[1, {"no":"code"}]')])
      expect(parseQueryWarnings(bad as any)).toEqual([]);
  });

  it('a query returns the body and publishes the X-Query-Warnings of its response', async () => {
    const { api } = service(undefined, [{ name: 'r' }], { 'X-Query-Warnings': header });
    const published: QueryWarning[][] = [];
    api.queryWarnings$.subscribe(w => published.push(w));
    expect(await firstValueFrom(api.minioQuery('Simple search', 'Rome', {}, '', 'public', undefined)!)).toEqual([{ name: 'r' }]);
    expect(published).toEqual([warnings]);
  });

  it('no header: nothing published', async () => {
    const { api } = service(undefined, []);
    const published: any[] = [];
    api.queryWarnings$.subscribe(w => published.push(w));
    await firstValueFrom(api.graphqlQuery('{ sources { id } }', 'public'));
    expect(published).toEqual([]);
  });

  it('getSimpleSearchLimits: the warnings of /api/query/simple/limits, [] when unavailable', async () => {
    const ok = service(undefined, (url: string) => of({ warnings }));
    expect(await ok.api.getSimpleSearchLimits()).toEqual(warnings);
    expect(ok.http.calls[0].url).toBe('http://qe/api/query/simple/limits');
    const missing = service(undefined, () => throwError(() => new Error('404')));
    expect(await missing.api.getSimpleSearchLimits()).toEqual([]);
    const odd = service(undefined, () => of({}));
    expect(await odd.api.getSimpleSearchLimits()).toEqual([]);
  });
});

describe('getKeysWithValuesNotIndexed', () => {
  it('the keys of /api/keys/notIndexed; [] when unavailable or odd', async () => {
    const ok = service(undefined, () => of({ keys: ['value', 3] }));
    expect(await ok.api.getKeysWithValuesNotIndexed()).toEqual(['value']);
    expect(ok.http.calls[0].url).toBe('http://qe/api/keys/notIndexed');
    expect(await service(undefined, () => throwError(() => new Error('404'))).api.getKeysWithValuesNotIndexed()).toEqual([]);
    expect(await service(undefined, () => of([])).api.getKeysWithValuesNotIndexed()).toEqual([]);
  });
});

describe('collections', () => {
  it('Advanced search: collections in the body; Simple search: as a comma separated param; none when undefined', () => {
    const { api } = service();
    expect(api.buildQueryRequest('Advanced search', '', { k: 'v' }, '', 'public', undefined, { limit: 50, skip: { api: 50 } }, ['api'])!.body)
      .toEqual({ mongoQuery: { k: 'v' }, page: { limit: 50, skip: { api: 50 } }, collections: ['api'] });
    expect(api.buildQueryRequest('Simple search', 'Rome', {}, '', 'public', undefined, undefined, ['api', 'minio'])!.params)
      .toEqual({ value: 'Rome', collections: 'api,minio' });
    expect(api.buildQueryRequest('Simple search', 'Rome', {}, '', 'public', undefined)!.params).toEqual({ value: 'Rome' });
  });

  it('suggestions and notIndexed with ?collections=', async () => {
    const gets: any[] = [];
    const http = {
      get: (url: string, options: any) => {
        gets.push({ url, params: Object.fromEntries((options?.params?.keys() ?? []).map((k: string) => [k, options.params.get(k)])) });
        return of(url.endsWith('/notIndexed') ? { keys: [] } : { items: [], hasMore: false });
      },
    };
    const api = new BeopenAPIService(http as any, fakeConfig({ beopenApiBaseUrl: 'http://be', queryEngineBaseUrl: 'http://qe' }) as any);
    await api.getKeys('a', 0, 100, ['orion']);
    await api.getEntries('k', '', 0, 100, {}, ['api', 'minio']);
    await api.getKeysWithValuesNotIndexed(['orion']);
    expect(gets.map(g => g.params.collections)).toEqual(['orion', 'api,minio', 'orion']);
    // no collection chosen: empty answers, no request
    expect(await api.getKeys('a', 0, 100, [])).toEqual({ items: [], hasMore: false });
    expect(await api.getEntries('k', '', 0, 100, {}, [])).toEqual({ items: [], hasMore: false });
    expect(await api.getKeysWithValuesNotIndexed([])).toEqual([]);
    expect(gets.length).toBe(3);
  });

  it('getCollections: the list of /api/collections, [] for an older Query-Engine', async () => {
    const ok = service(undefined, () => of({ collections: [{ id: 'api', advancedSearch: true, simpleSearch: true, default: true, sql: true }, { id: 'orion', advancedSearch: true, simpleSearch: false, sql: false }, { nope: 1 }] }));
    expect(await ok.api.getCollections()).toEqual([{ id: 'api', advancedSearch: true, simpleSearch: true, default: true, sql: true }, { id: 'orion', advancedSearch: true, simpleSearch: false, sql: false }]);
    expect(await service(undefined, () => throwError(() => new Error('404'))).api.getCollections()).toEqual([]);
  });

  it('page sizes: never above the limits of the Query-Engine (GET /api/collections), not capped if it does not say', async () => {
    const settings = { beopenApiBaseUrl: 'http://be', advancedSearchPageSize: 5000, suggestionsPageSize: 2000 };
    const newer = service(settings, () => of({ collections: [], limits: { advancedSearch: 1000, suggestions: 500 } }));
    expect([newer.api.advancedSearchPageSize(), newer.api.suggestionsPageSize()]).toEqual([5000, 2000]); // not known yet
    await newer.api.getCollections();
    expect([newer.api.advancedSearchPageSize(), newer.api.suggestionsPageSize()]).toEqual([1000, 500]);
    const older = service(settings, () => of({ collections: [] }));
    await older.api.getCollections();
    expect([older.api.advancedSearchPageSize(), older.api.suggestionsPageSize()]).toEqual([5000, 2000]);
    const small = service({ beopenApiBaseUrl: 'http://be' }, () => of({ collections: [], limits: { advancedSearch: 20 } }));
    await small.api.getCollections();
    expect([small.api.advancedSearchPageSize(), small.api.suggestionsPageSize()]).toEqual([20, 100]);
  });


  it('advancedSearchPageSize: config.json advancedSearchPageSize if a positive integer, else 50', () => {
    expect(service().api.advancedSearchPageSize()).toBe(50);
    expect(service({ beopenApiBaseUrl: 'http://be', advancedSearchPageSize: 5000 }).api.advancedSearchPageSize()).toBe(5000);
    expect(service({ beopenApiBaseUrl: 'http://be', advancedSearchPageSize: '200' }).api.advancedSearchPageSize()).toBe(200);
    for (const wrong of [0, -5, 2.5, 'many', null])
      expect(service({ beopenApiBaseUrl: 'http://be', advancedSearchPageSize: wrong }).api.advancedSearchPageSize()).toBe(50);
  });

  it('collectionLabel: config.json collectionLabels, else the defaults, else the id', () => {
    expect(service().api.collectionLabel('api')).toBe('Sources');
    expect(service().api.collectionLabel('orion')).toBe('Datapoints');
    expect(service({ beopenApiBaseUrl: 'http://be', collectionLabels: { orion: 'Eurostat' } }).api.collectionLabel('orion')).toBe('Eurostat');
    expect(service().api.collectionLabel('other')).toBe('other');
    // the collections of the other connectors (declared in the Query-Engine config)
    expect(['sql', 'cassandra', 'redis', 'mongodb', 'elasticsearch', 'kafka'].map(id => service().api.collectionLabel(id))).toEqual(['Databases', 'Cassandra', 'Redis', 'MongoDB', 'Elasticsearch', 'Kafka']);
  });
});

describe('getStatusLog', () => {
  it('GET /api/statuslog with the page and the filters given; a missing answer as an empty page', async () => {
    const calls: any[] = [];
    const http = { get: (url: string, options: any) => { calls.push({ url, options }); return of({ items: [{ createdAt: 'x' }], total: 7, masked: false }); } };
    const api = new BeopenAPIService(http as any, fakeConfig({ beopenApiBaseUrl: 'http://be', queryEngineBaseUrl: 'http://qe' }) as any);
    const page = await api.getStatusLog({ from: '2026-11-01T00:00:00.000Z', url: 'example' }, { limit: 50, skip: 100 });
    expect(calls).toEqual([{ url: 'http://qe/api/statuslog', options: { params: { limit: '50', skip: '100', from: '2026-11-01T00:00:00.000Z', url: 'example' } } }]);
    expect(page).toEqual({ items: [{ createdAt: 'x' }], total: 7, masked: false, ignoredExcluded: 0 });
    const empty = new BeopenAPIService({ get: () => of(null) } as any, fakeConfig({ beopenApiBaseUrl: 'http://be' }) as any);
    expect(await empty.getStatusLog({}, { limit: 50, skip: 0 })).toEqual({ items: [], total: 0, masked: true, ignoredExcluded: 0 });
  });
});


describe('status log ignored urls', () => {
  it('GET / POST { url } / DELETE ?url= on /api/statuslog/ignored: the list of the answer', async () => {
    const calls: any[] = [];
    const answer = { urls: [{ url: 'https://api.example/x' }] };
    const http = {
      get: (url: string) => { calls.push(['GET', url]); return of(answer); },
      post: (url: string, body: any) => { calls.push(['POST', url, body]); return of(answer); },
      delete: (url: string, options: any) => { calls.push(['DELETE', url, options]); return of({ urls: [] }); },
    };
    const api = new BeopenAPIService(http as any, fakeConfig({ beopenApiBaseUrl: 'http://be', queryEngineBaseUrl: 'http://qe' }) as any);
    expect(await api.getStatusLogIgnored()).toEqual(answer.urls);
    expect(await api.ignoreStatusLogUrl('https://api.example/x')).toEqual(answer.urls);
    expect(await api.restoreStatusLogUrl('https://api.example/x')).toEqual([]);
    expect(calls).toEqual([
      ['GET', 'http://qe/api/statuslog/ignored'],
      ['POST', 'http://qe/api/statuslog/ignored', { url: 'https://api.example/x' }],
      ['DELETE', 'http://qe/api/statuslog/ignored', { params: { url: 'https://api.example/x' } }],
    ]);
  });
});

describe('buildQueryRequest: unwrap', () => {
  it('Advanced search: unwrap / unwrapOnlyArrayOfObjects / unwrapPath in the query string (a field of the same name stays in the body)', () => {
    const { api } = service();
    expect(api.buildQueryRequest('Advanced search', '', { city: 'Rome', unwrap: 'x' }, '', 'public', 'JSON', undefined, undefined, { unwrap: true, onlyArrayOfObjects: true })!.params)
      .toEqual({ format: 'JSON', unwrap: 'true', unwrapOnlyArrayOfObjects: 'true' });
    expect(api.buildQueryRequest('Advanced search', '', { city: 'Rome' }, '', 'public', 'JSON', undefined, undefined, { unwrap: true })!.params)
      .toEqual({ format: 'JSON', unwrap: 'true' });
    expect(api.buildQueryRequest('Advanced search', '', { city: 'Rome' }, '', 'public', 'JSON', undefined, undefined, { unwrap: true, path: 'data.items' })!.params)
      .toEqual({ format: 'JSON', unwrap: 'true', unwrapPath: 'data.items' });
    expect(api.buildQueryRequest('Advanced search', '', { city: 'Rome' }, '', 'public', 'JSON', undefined, undefined, { unwrap: false, onlyArrayOfObjects: true })!.params)
      .toEqual({ format: 'JSON' });
  });

  it('result fields: select / extract / narrow with the paths comma-separated, with or without unwrap', () => {
    const { api } = service();
    const params = (unwrap: any) => api.buildQueryRequest('Advanced search', '', { city: 'Rome' }, '', 'public', 'JSON', undefined, undefined, unwrap)!.params;
    expect(params({ unwrap: false, fields: { mode: 'select', paths: ['b.c', 'b.e'] } })).toEqual({ format: 'JSON', select: 'b.c,b.e' });
    expect(params({ unwrap: false, fields: { mode: 'narrow', paths: ['b.c'] } })).toEqual({ format: 'JSON', narrow: 'b.c' });
    expect(params({ unwrap: true, path: 'data', fields: { mode: 'extract', paths: ['b.c'] } }))
      .toEqual({ format: 'JSON', unwrap: 'true', unwrapPath: 'data', extract: 'b.c' });
    expect(params({ unwrap: false, fields: { mode: 'select', paths: [] } })).toEqual({ format: 'JSON' });
  });
});
