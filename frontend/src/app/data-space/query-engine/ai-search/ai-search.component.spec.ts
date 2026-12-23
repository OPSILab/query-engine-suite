import { beforeEach, describe, expect, it } from 'vitest';
import { AiSearchComponent } from './ai-search.component';
import { BeopenAPIService } from '../../../services/be-open.service';

beforeEach(() => localStorage.clear());

const SERVER = { provider: 'openai', model: 'm1' };
const info = (extra: any = {}) => ({ enabled: true, server: SERVER, personalKeys: false, providers: [], ...extra });

// the real service on a fake HttpClient: the component's request goes through the real request builder
function create({ info: given = info(), answer = (_body: any) => ({ reply: 'ok', query: null }) as any } = {}) {
  const requests: any[] = [];
  const http = {
    get: () => { throw new Error('not expected'); },
    post: (url: string, body: any, options: any) => {
      requests.push({ url, body, options });
      const value = answer(body);
      return value instanceof Error ? { subscribe: (observer: any) => observer.error(Object.assign(new Error('HTTP'), { error: value.message })) } : { subscribe: (observer: any) => { observer.next(value); observer.complete(); } };
    },
  };
  const api = new BeopenAPIService(http as any, { getSettings: (key?: string) => key ? undefined : { queryEngineBaseUrl: 'http://qe' } } as any);
  const comp = new AiSearchComponent(api, { currentLang: 'it', defaultLang: 'en' } as any);
  comp.info = given;
  comp.visibility = 'private';
  comp.ngOnChanges({ info: {} as any });
  return { comp, requests };
}

describe('AiSearchComponent', () => {
  it('the model of the server, or the own one when it is the only possible; both: the user chooses', () => {
    expect(create().comp.source).toBe('server');
    expect(create({ info: info({ server: null, personalKeys: true, providers: ['openai', 'gemini'] }) }).comp.source).toBe('own');
    const both = create({ info: info({ personalKeys: true, providers: ['openai', 'gemini'] }) }).comp;
    expect(both.source).toBe('server');
    expect(both.canChoose).toBe(true);
    expect(both.own.provider).toBe('openai');
    expect(create().comp.canChoose).toBe(false);
  });

  it('sends the conversation, the collections, the language; shows the answer with its proposal', async () => {
    const proposal = { mode: 'simple', text: 'bike' };
    const { comp, requests } = create({ answer: () => ({ reply: 'Looking for bike.', query: proposal, warnings: [], dropped: ['x'] }) });
    comp.collections = ['api', 'orion'];
    comp.draft = '  bike  ';
    await comp.send();
    expect(requests).toHaveLength(1);
    expect(requests[0].url).toBe('http://qe/api/ai/search');
    expect(requests[0].body).toEqual({ messages: [{ role: 'user', content: 'bike' }], collections: ['api', 'orion'], lang: 'it' });
    expect(requests[0].options.headers.get('visibility')).toBe('private');
    expect(comp.draft).toBe('');
    expect(comp.busy).toBe(false);
    expect(comp.items.map(i => [i.role, i.text])).toEqual([['user', 'bike'], ['assistant', 'Looking for bike.']]);
    expect(comp.items[1].answer?.query).toEqual(proposal);
    expect(comp.items[1].answer?.dropped).toEqual(['x']);

    // the next request tells the model what it proposed
    comp.draft = 'only in api';
    await comp.send();
    expect(requests[1].body.messages).toEqual([
      { role: 'user', content: 'bike' },
      { role: 'assistant', content: 'Looking for bike.\n[proposed: {"mode":"simple","text":"bike"}]' },
      { role: 'user', content: 'only in api' },
    ]);
  });

  it('nothing is sent without a request, while busy or with no collection to search', async () => {
    const { comp, requests } = create();
    await comp.send();
    comp.draft = 'x';
    comp.blocked = true;
    expect(comp.canSend).toBe(false);
    await comp.send();
    comp.blocked = false;
    comp.busy = true;
    expect(comp.canSend).toBe(false);
    expect(requests).toEqual([]);
  });

  it('the own model: sent with the request, only the provider and the model are remembered', async () => {
    const { comp, requests } = create({ info: info({ server: null, personalKeys: true, providers: ['openai', 'gemini'] }) });
    comp.draft = 'x';
    expect(comp.canSend).toBe(false); // model and key are missing
    comp.own = { provider: 'gemini', model: ' gemini-x ', apiKey: ' secret-key ' };
    expect(comp.canSend).toBe(true);
    await comp.send();
    expect(requests[0].body.llm).toEqual({ provider: 'gemini', model: 'gemini-x', apiKey: 'secret-key' });
    expect(JSON.parse(localStorage.getItem(AiSearchComponent.STORAGE_KEY)!)).toEqual({ provider: 'gemini', model: ' gemini-x ' });
    expect(Object.values(localStorage).join('')).not.toContain('secret-key');
    // another page: the provider and the model are back, the key is not
    const again = create({ info: info({ server: null, personalKeys: true, providers: ['openai', 'gemini'] }) }).comp;
    expect(again.own).toEqual({ provider: 'gemini', model: ' gemini-x ', apiKey: '' });
  });

  it('the model of the server is sent without a key', async () => {
    const { comp, requests } = create();
    comp.draft = 'x';
    await comp.send();
    expect(requests[0].body.llm).toBeUndefined();
  });

  it('an error is shown, the request stays in the conversation, the next one can be sent', async () => {
    let fail = true;
    const { comp } = create({ answer: () => (fail ? new Error('Too many requests: wait a minute') : { reply: 'ok', query: null }) });
    comp.draft = 'x';
    await comp.send();
    expect(comp.error).toBe('Too many requests: wait a minute');
    expect(comp.busy).toBe(false);
    expect(comp.items.map(i => i.role)).toEqual(['user']);
    fail = false;
    comp.draft = 'again';
    await comp.send();
    expect(comp.error).toBeNull();
    expect(comp.items.map(i => i.role)).toEqual(['user', 'user', 'assistant']);
  });

  it('applies a proposal: with or without running it; a new conversation clears', async () => {
    const proposal = { mode: 'sql', sql: 'SELECT * FROM sources' };
    const { comp } = create({ answer: () => ({ reply: 'SQL.', query: proposal }) });
    const taken: any[] = [];
    comp.apply.subscribe(a => taken.push(a));
    comp.draft = 'x';
    await comp.send();
    comp.use(comp.items[1], false);
    comp.use(comp.items[1], true);
    comp.use(comp.items[0], true); // a message of the user has none
    expect(taken).toEqual([{ query: proposal, run: false }, { query: proposal, run: true }]);
    expect(comp.code(proposal as any)).toBe('SELECT * FROM sources');
    expect(comp.modeLabel(proposal as any)).toBe('Query SQL');
    comp.clear();
    expect(comp.items).toEqual([]);
  });

  it('Ctrl+Enter sends', async () => {
    const { comp, requests } = create();
    comp.draft = 'x';
    let prevented = false;
    comp.onKey({ key: 'Enter', ctrlKey: true, metaKey: false, preventDefault: () => (prevented = true) } as any);
    await new Promise(resolve => setTimeout(resolve));
    expect(prevented).toBe(true);
    expect(requests).toHaveLength(1);
    comp.draft = 'y';
    comp.onKey({ key: 'Enter', ctrlKey: false, metaKey: false, preventDefault: () => { throw new Error('no'); } } as any);
    expect(requests).toHaveLength(1);
  });
});
