import { Component, OnInit, ChangeDetectionStrategy, ChangeDetectorRef } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { TranslateService } from '@ngx-translate/core';
import { firstValueFrom } from 'rxjs';
import { renderMarkdown } from './markdown';

/** A week of assets/changelog/index.json ("2026-W51"): its files are assets/changelog/<lang>/<year>/W<nn>.md */
export interface ChangelogWeek {
  week: string;
  from?: string;
  to?: string;
}

export type ChangelogLanguage = 'it' | 'en';
const LANGUAGE_KEY = 'qe.changelogLanguage';

/**
 * /changelog: the changes of the suite week by week (assets/changelog, written in the repository), in Italian or in
 * English (chosen here, remembered in the browser; first the language of the site). No request to the backends.
 */
@Component({
  selector: 'app-changelog',
  templateUrl: './changelog.component.html',
  styleUrls: ['../shared/admin-page.scss', './changelog.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class ChangelogComponent implements OnInit {
  weeks: ChangelogWeek[] = [];
  /** the years of the weeks, newest first; the weeks shown are those of `year` */
  years: string[] = [];
  year = '';
  selected?: ChangelogWeek;
  language: ChangelogLanguage;
  html = '';
  loading = true;
  error = '';
  /** the file shown is in the other language (none in the one chosen) */
  fallback = false;

  constructor(private http: HttpClient, private translate: TranslateService, private cdr: ChangeDetectorRef) {
    this.language = ChangelogComponent.initialLanguage(this.translate?.currentLang || this.translate?.defaultLang);
  }

  static initialLanguage(siteLanguage?: string): ChangelogLanguage {
    try {
      const saved = localStorage.getItem(LANGUAGE_KEY);
      if (saved === 'it' || saved === 'en') return saved;
    } catch {
      // not remembered
    }
    return String(siteLanguage || '').toLowerCase().startsWith('it') ? 'it' : 'en';
  }

  /** "December 14 - 20, 2026": the days of a week, in the language of the changelog */
  static period(week: ChangelogWeek, language: ChangelogLanguage): string {
    if (!week.from || !week.to) return '';
    const from = new Date(week.from + 'T00:00:00Z'), to = new Date(week.to + 'T00:00:00Z');
    if (isNaN(from.getTime()) || isNaN(to.getTime())) return '';
    const locale = language === 'it' ? 'it-IT' : 'en-GB';
    const day = (d: Date, month: boolean) => d.toLocaleDateString(locale, { day: 'numeric', ...(month ? { month: 'short' } : {}), timeZone: 'UTC' });
    return `${day(from, from.getUTCMonth() !== to.getUTCMonth())} - ${day(to, true)} ${to.getUTCFullYear()}`;
  }

  async ngOnInit(): Promise<void> {
    try {
      const index: any = await firstValueFrom(this.http.get('assets/changelog/index.json'));
      this.weeks = (Array.isArray(index?.weeks) ? index.weeks : []).filter((w: any) => w && typeof w.week === 'string' && /^\d{4}-W\d{2}$/.test(w.week));
    } catch {
      this.weeks = [];
    }
    this.years = [...new Set(this.weeks.map(w => w.week.slice(0, 4)))].sort().reverse();
    this.year = this.years[0] || '';
    this.selected = this.weeks[0];
    if (this.selected) await this.show();
    else this.loading = false;
    this.cdr.markForCheck();
  }

  /** the weeks of the year chosen */
  get weeksOfYear(): ChangelogWeek[] {
    return this.weeks.filter(w => w.week.startsWith(this.year + '-'));
  }

  /** another year: its newest week */
  async chooseYear(year: string): Promise<void> {
    this.year = year;
    this.selected = this.weeksOfYear[0] || this.selected;
    await this.show();
  }

  /** the file of a week in a language: assets/changelog/it/2026/W51.md */
  static fileOf(week: string, language: ChangelogLanguage): string {
    return `assets/changelog/${language}/${week.slice(0, 4)}/${week.slice(5)}.md`;
  }

  periodOf(week: ChangelogWeek): string {
    return ChangelogComponent.period(week, this.language);
  }

  async choose(week: string): Promise<void> {
    this.selected = this.weeks.find(w => w.week === week) || this.selected;
    await this.show();
  }

  async setLanguage(language: ChangelogLanguage): Promise<void> {
    this.language = language;
    try {
      localStorage.setItem(LANGUAGE_KEY, language);
    } catch {
      // not remembered
    }
    await this.show();
  }

  /** the file of the week chosen, in the language chosen (else in the other one) */
  async show(): Promise<void> {
    if (!this.selected) return;
    this.loading = true;
    this.error = '';
    this.cdr.markForCheck();
    const other: ChangelogLanguage = this.language === 'it' ? 'en' : 'it';
    const read = (language: ChangelogLanguage) => firstValueFrom(this.http.get(ChangelogComponent.fileOf(this.selected!.week, language), { responseType: 'text' }));
    try {
      this.html = renderMarkdown(await read(this.language));
      this.fallback = false;
    } catch {
      try {
        this.html = renderMarkdown(await read(other));
        this.fallback = true;
      } catch {
        this.html = '';
        this.error = 'Changelog not found';
      }
    }
    this.loading = false;
    this.cdr.markForCheck();
  }
}
