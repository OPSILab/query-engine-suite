import { afterEach, describe, expect, it } from 'vitest';
import { of, throwError } from 'rxjs';
import { ChangelogComponent } from './changelog.component';

// a fake HttpClient: the files of assets/changelog
const http = (files: Record<string, any>) => ({
  get: (url: string) => url in files ? of(files[url]) : throwError(() => new Error('404 ' + url)),
}) as any;
const translate = (lang = 'en') => ({ currentLang: lang, defaultLang: 'en' }) as any;
const cdr = { markForCheck: () => { } } as any;

afterEach(() => localStorage.clear());

describe('the Changelog page', () => {
  const index = { weeks: [{ week: '2026-W51', from: '2026-12-14', to: '2026-12-20' }, { week: '2026-W50', from: '2026-12-07', to: '2026-12-13' }, { week: 'bad' }] };

  it('the newest week in the language of the site; another week, another language (remembered)', async () => {
    const component = new ChangelogComponent(http({
      'assets/changelog/index.json': index,
      'assets/changelog/en/2026/W51.md': '# Week 51\n\n- **new** connector',
      'assets/changelog/it/2026/W51.md': '# Settimana 51',
      'assets/changelog/en/2026/W50.md': '# Week 50',
    }), translate('en'), cdr);
    await component.ngOnInit();
    expect(component.weeks.map(w => w.week)).toEqual(['2026-W51', '2026-W50']);
    expect(component.html).toBe('<h2>Week 51</h2><ul><li><strong>new</strong> connector</li></ul>');
    await component.choose('2026-W50');
    expect(component.html).toBe('<h2>Week 50</h2>');
    await component.setLanguage('it');
    expect(component.html).toBe('<h2>Week 50</h2>'); // no Italian file: the English one
    expect(component.fallback).toBe(true);
    await component.choose('2026-W51');
    expect([component.html, component.fallback]).toEqual(['<h2>Settimana 51</h2>', false]);
    expect(ChangelogComponent.initialLanguage('en')).toBe('it');
  });

  it('the weeks by year, newest first: another year opens its newest week', async () => {
    const component = new ChangelogComponent(http({
      'assets/changelog/index.json': { weeks: [{ week: '2027-W01' }, { week: '2026-W52' }, { week: '2026-W51' }] },
      'assets/changelog/en/2027/W01.md': '# Week 1',
      'assets/changelog/en/2026/W52.md': '# Week 52',
    }), translate('en'), cdr);
    await component.ngOnInit();
    expect([component.years, component.year, component.weeksOfYear.map(w => w.week)]).toEqual([['2027', '2026'], '2027', ['2027-W01']]);
    await component.chooseYear('2026');
    expect([component.selected?.week, component.weeksOfYear.length, component.html]).toEqual(['2026-W52', 2, '<h2>Week 52</h2>']);
    expect(ChangelogComponent.fileOf('2026-W51', 'it')).toBe('assets/changelog/it/2026/W51.md');
  });

  it('no index: empty; a week without files: an error', async () => {
    const empty = new ChangelogComponent(http({}), translate(), cdr);
    await empty.ngOnInit();
    expect([empty.weeks, empty.loading]).toEqual([[], false]);
    const missing = new ChangelogComponent(http({ 'assets/changelog/index.json': index }), translate('it'), cdr);
    await missing.ngOnInit();
    expect([missing.language, missing.error, missing.html]).toEqual(['it', 'Changelog not found', '']);
  });

  it('the days of a week', () => {
    expect(ChangelogComponent.period({ week: '2026-W51', from: '2026-12-14', to: '2026-12-20' }, 'en')).toBe('14 - 20 Dec 2026');
    expect(ChangelogComponent.period({ week: '2026-W53', from: '2026-12-28', to: '2027-01-03' }, 'it')).toBe('28 dic - 3 gen 2027');
    expect(ChangelogComponent.period({ week: '2026-W51' }, 'en')).toBe('');
  });
});
