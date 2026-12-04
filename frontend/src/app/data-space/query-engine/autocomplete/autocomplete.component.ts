import { ChangeDetectionStrategy, ChangeDetectorRef, Component, ElementRef, HostListener, ViewChild, AfterViewInit, OnDestroy, EventEmitter, Output, Input } from '@angular/core';
import { BeopenAPIService, SuggestionEntry, SuggestionsPage } from '../../../services/be-open.service';

// Key / value field of the "Advanced search" rows, with suggestions from the Query-Engine's keys / values /
// entries, read one page at a time ("Load more" at the end of the list): the backend never reads them all.
//  - the other field of the row is empty: keys (or values) starting with the text;
//  - the other field is filled: only the pairs that exist (entries), with the other field matched exactly when
//    its text exists as it is (key "source" chosen: no "sourceId" values), else by prefix.
// The first page for an empty field can be read in advance by the parent ([preloaded]): a click shows it at once.
@Component({
  selector: 'autocomplete',
  changeDetection: ChangeDetectionStrategy.OnPush,
  templateUrl: './autocomplete.component.html',
  styleUrls: ['./autocomplete.component.scss'],
  standalone: false
})
export class AutocompleteComponent implements AfterViewInit, OnDestroy {

  @Input() placeholder;
  /** Initial text of the field (e.g. set by the "Demo" button). */
  @Input() value;
  @Input() mode: 'key' | 'value';
  /** The row's key, when this is the value field. */
  @Input() key;
  /** The row's value, when this is the key field. */
  @Input() v;
  /**
   * First page of keys (or values) read in advance by the parent, shown when the field and the other field are
   * empty. If it failed, the page is read now.
   */
  @Input() preloaded?: Promise<SuggestionsPage<string>>;
  /** Only the suggestions of these collections (the "Search in" choice); undefined: all of them. */
  @Input() collections?: string[];
  /** Only the suggestions of this Advanced search file type (JSON, CSV, GeoJSON, "object"); undefined: all of them. */
  @Input() format?: string;
  /** Value field: the key has values that are not suggested (not indexed), the dropdown says so. */
  @Input() valuesNotSuggested = false;
  /** Kept for the parent's bindings; not needed any more (the entries are matched by the backend). */
  @Input() otherVerified;
  @ViewChild('autoInput') input;
  /** The text, at every change and at every selection. */
  @Output() output = new EventEmitter<any>();
  /** Whether the text is one of the suggestions. */
  @Output() ver = new EventEmitter<boolean>();

  /** What the dropdown lists. */
  suggestions: string[] = [];
  hasMore = false;
  loadingSuggestions = false;
  private skip = 0;
  // stale responses (the text changed meanwhile) are ignored
  private requestSeq = 0;
  // other field matched exactly (decided on the first page, kept for "Load more")
  private exactOther = false;

  // Plain `position: fixed` markup in this component's own template (no CDK overlay, see the history in
  // app.component.ts). dropdownOpen/panelTop/panelLeft/panelWidth are its state.
  dropdownOpen = false;
  panelTop: number | null = 0;
  panelBottom: number | null = null;
  panelLeft = 0;
  panelWidth = 0;
  panelMaxHeight = AutocompleteComponent.PANEL_MAX_HEIGHT;

  // The panel is position: fixed, so it doesn't add to the page height: near the bottom of a short page
  // it used to run past the viewport with no way to scroll to its end. Now its height is clamped to the
  // space left in the viewport (keeping a visible margin), it opens upwards when below there's almost no
  // room, and the page gets extra room at the bottom (ds-dropdown-room in styles.scss) so it can be
  // scrolled up to give the panel more space - only when the panel needs it (decided when it opens: too
  // little space below the field, and the page can't be scrolled enough). Added at every opening, that
  // room made the page 500px taller under a field in the middle of the screen, and Chrome sometimes
  // scrolled the page into it (the form moved up, an empty area below) until the next scroll or click.
  private static readonly PANEL_MAX_HEIGHT = 260;
  private static readonly PANEL_GAP = 4;           // between input and panel
  private static readonly VIEWPORT_MARGIN = 16;    // between panel and viewport edge
  private static readonly MIN_PANEL_HEIGHT = 120;  // below this, open upwards if there's more room there
  private static openDropdowns = 0;                // shared by every instance (key + value fields, all rows)
  private static roomDropdowns = 0;                // open dropdowns that asked for the extra room
  static readonly ROOM = 500;                      // the height of the extra room (styles.scss)
  private needsRoom = false;
  private static readonly MAX_ROWS = 6;            // the field grows with long values up to this many lines

  // Grows the field (a textarea) to show the whole value, up to MAX_ROWS lines - beyond that it
  // scrolls instead, so a very long value doesn't take over the view. Also keeps it single-line
  // (pasted line breaks become spaces) and puts the full value in the tooltip.
  private autoResize(): void {
    const el = this.input?.nativeElement as HTMLTextAreaElement;
    if (!el || typeof window === 'undefined')
      return;
    if (/[\r\n]/.test(el.value))
      el.value = el.value.replace(/[\r\n]+/g, ' ');
    const style = window.getComputedStyle(el);
    const px = (v: string) => parseFloat(v) || 0;
    const borders = px(style.borderTopWidth) + px(style.borderBottomWidth);
    const padding = px(style.paddingTop) + px(style.paddingBottom);
    const maxHeight = px(style.lineHeight) * AutocompleteComponent.MAX_ROWS + padding + borders;
    el.style.height = 'auto';
    const needed = el.scrollHeight + borders;
    el.style.height = Math.min(needed, maxHeight) + 'px';
    el.style.overflowY = needed > maxHeight ? 'auto' : 'hidden';
    el.title = el.value;
  }

  constructor(
    private beopenAPI: BeopenAPIService,
    private cdr: ChangeDetectorRef,
    private el: ElementRef<HTMLElement>,
  ) {
  }

  private resizeObserver?: ResizeObserver;

  ngAfterViewInit() {
    // The field is uncontrolled (read through input.nativeElement.value, so typing never fights change
    // detection): the initial value is set once here.
    if (this.value) {
      this.input.nativeElement.value = this.value;
    }
    this.autoResize();
    // That first measure can come before the page layout is final: a value filled in while the page is still
    // loading (a link with the filters, ?key=...&value=...) was measured on a narrower field and kept the height
    // of several lines. Measured again whenever the width of the field changes, and once the fonts are loaded.
    if (typeof ResizeObserver !== 'undefined') {
      let width = -1;
      this.resizeObserver = new ResizeObserver(([entry]) => {
        const current = Math.round(entry.contentRect.width);
        if (current !== width) { // a height set by autoResize() doesn't measure again
          width = current;
          this.autoResize();
        }
      });
      this.resizeObserver.observe(this.input.nativeElement);
    }
    (typeof document !== 'undefined' ? document.fonts?.ready : undefined)?.then(() => this.autoResize());
  }

  get showNotSuggestedNote(): boolean {
    return this.mode === 'value' && !!this.valuesNotSuggested;
  }

  private get text(): string {
    return this.input?.nativeElement?.value ?? '';
  }

  onFocus(): void {
    this.refresh();
    this.openDropdown();
  }

  onInputEvent(): void {
    this.autoResize();
    this.output.emit(this.text);
    this.refresh();
    this.openDropdown();
  }

  /** First page of suggestions for the current text (and other field). */
  refresh(): Promise<void> {
    this.skip = 0;
    this.suggestions = [];
    this.hasMore = false;
    return this.load(true);
  }

  /** Next page, appended. */
  loadMore(event?: Event): Promise<void> {
    event?.stopPropagation();
    if (!this.hasMore || this.loadingSuggestions) return Promise.resolve();
    return this.load(false);
  }

  private async load(first: boolean): Promise<void> {
    const seq = ++this.requestSeq;
    const text = this.text;
    this.loadingSuggestions = true;
    this.cdr.markForCheck();
    try {
      const page = await this.fetchPage(text, this.skip, first);
      if (seq !== this.requestSeq) return; // the text changed meanwhile
      this.skip += page.read; // the next page starts after what was read, whatever the page size
      const seen = new Set(this.suggestions);
      this.suggestions = this.suggestions.concat(page.options.filter(option => !seen.has(option) && seen.add(option)));
      this.hasMore = page.hasMore;
      this.ver.emit(this.suggestions.includes(text));
    } catch (error) {
      if (seq === this.requestSeq) {
        console.error('Suggestions could not be loaded', error);
        this.hasMore = false;
      }
    } finally {
      if (seq === this.requestSeq) {
        this.loadingSuggestions = false;
        this.cdr.markForCheck();
      }
    }
  }

  private async fetchPage(text: string, skip: number, first: boolean): Promise<{ options: string[]; hasMore: boolean; read: number }> {
    const other = String((this.mode === 'key' ? this.v : this.key) ?? '');
    if (!other) {
      if (!text && skip === 0 && this.preloaded) {
        try {
          const page = await this.preloaded;
          return { options: page.items.map(String), hasMore: page.hasMore, read: page.items.length };
        } catch {
          // read it now
        }
      }
      const size = this.beopenAPI.suggestionsPageSize();
      const page = this.mode === 'key'
        ? await this.beopenAPI.getKeys(text, skip, size, this.collections, this.format)
        : await this.beopenAPI.getValues(text, skip, size, this.collections, this.format);
      return { options: page.items.map(String), hasMore: page.hasMore, read: page.items.length };
    }
    // pairs that exist; the other field exactly when its text exists as it is, else by prefix
    const size = this.beopenAPI.suggestionsPageSize();
    const query = (exact: boolean) => this.mode === 'key'
      ? this.beopenAPI.getEntries(text, other, skip, size, { value: exact }, this.collections, this.format)
      : this.beopenAPI.getEntries(other, text, skip, size, { key: exact }, this.collections, this.format);
    let page = first || this.exactOther ? await query(true) : await query(false);
    if (first) {
      this.exactOther = page.items.length > 0;
      if (!this.exactOther) page = await query(false);
    }
    const pick = (entry: SuggestionEntry) => this.mode === 'key' ? entry.key : entry.value;
    return { options: page.items.map(pick), hasMore: page.hasMore, read: page.items.length };
  }

  private openDropdown(): void {
    const opening = !this.dropdownOpen;
    if (opening)
      AutocompleteComponent.setOpenDropdowns(+1);
    this.dropdownOpen = true;
    this.updatePanelPosition();
    if (opening && this.panelRoomNeeded()) {
      this.needsRoom = true;
      AutocompleteComponent.setRoomDropdowns(+1);
    }
    this.cdr.markForCheck();
  }

  closeDropdown(): void {
    if (this.dropdownOpen) {
      this.dropdownOpen = false;
      AutocompleteComponent.setOpenDropdowns(-1);
      this.releaseRoom();
      this.cdr.markForCheck();
    }
  }

  /**
   * The panel would be cut (less than its full height below the field) and the page can't be scrolled
   * enough to give it that space: the extra room is needed. The room already there (another dropdown)
   * doesn't count as scrollable page.
   */
  private panelRoomNeeded(): boolean {
    if (!this.input || typeof window === 'undefined' || typeof document === 'undefined')
      return false;
    const C = AutocompleteComponent;
    const rect = this.input.nativeElement.getBoundingClientRect();
    const spaceBelow = window.innerHeight - rect.bottom - C.PANEL_GAP - C.VIEWPORT_MARGIN;
    if (spaceBelow >= C.PANEL_MAX_HEIGHT)
      return false;
    const room = C.roomDropdowns > 0 ? C.ROOM : 0;
    const scrollable = document.documentElement.scrollHeight - room - window.innerHeight - window.scrollY;
    return spaceBelow + Math.max(0, scrollable) < C.PANEL_MAX_HEIGHT;
  }

  private releaseRoom(): void {
    if (this.needsRoom) {
      this.needsRoom = false;
      AutocompleteComponent.setRoomDropdowns(-1);
    }
  }

  ngOnDestroy(): void {
    this.resizeObserver?.disconnect();
    if (this.dropdownOpen) {
      this.dropdownOpen = false;
      AutocompleteComponent.setOpenDropdowns(-1);
      this.releaseRoom();
    }
  }

  // A counter rather than a toggle: moving from the key field to the value field opens the new
  // dropdown before the old one is closed by the outside click.
  private static setOpenDropdowns(delta: number): void {
    AutocompleteComponent.openDropdowns = Math.max(0, AutocompleteComponent.openDropdowns + delta);
    if (typeof document !== 'undefined')
      document.body.classList.toggle('ds-dropdown-open', AutocompleteComponent.openDropdowns > 0);
  }

  // The extra room at the bottom of the page (styles.scss), on <html> too: while it is there, the page
  // isn't scroll-anchored (overflow-anchor: none), so the browser doesn't move it when the room comes or goes.
  private static setRoomDropdowns(delta: number): void {
    const before = AutocompleteComponent.roomDropdowns;
    AutocompleteComponent.roomDropdowns = Math.max(0, before + delta);
    if (typeof document === 'undefined')
      return;
    const on = AutocompleteComponent.roomDropdowns > 0;
    if (on && !before)
      AutocompleteComponent.keepScroll();
    document.body.classList.toggle('ds-dropdown-room', on);
    document.documentElement.classList.toggle('ds-dropdown-room', on);
  }

  // The room only makes the page taller below what is on screen: nothing should move. Should the browser
  // scroll anyway in the next frames (as seen in Chrome: the page at the end of the room), the scroll goes
  // back where it was - unless the user scrolled meanwhile (wheel, touch, keys, the scrollbar).
  private static keepScroll(): void {
    if (typeof window === 'undefined' || typeof window.requestAnimationFrame !== 'function')
      return;
    const x = window.scrollX, y = window.scrollY;
    let userScrolled = false;
    const events = ['wheel', 'touchmove', 'keydown', 'mousedown'];
    const mark = () => userScrolled = true;
    events.forEach(event => window.addEventListener(event, mark, { passive: true, capture: true }));
    const restore = () => {
      if (!userScrolled && (window.scrollY !== y || window.scrollX !== x))
        window.scrollTo(x, y);
    };
    window.requestAnimationFrame(() => {
      restore();
      window.requestAnimationFrame(() => {
        restore();
        events.forEach(event => window.removeEventListener(event, mark, { capture: true }));
      });
    });
  }

  private updatePanelPosition(): void {
    if (!this.input) {
      return;
    }
    const C = AutocompleteComponent;
    const rect = this.input.nativeElement.getBoundingClientRect();
    const spaceBelow = window.innerHeight - rect.bottom - C.PANEL_GAP - C.VIEWPORT_MARGIN;
    const spaceAbove = rect.top - C.PANEL_GAP - C.VIEWPORT_MARGIN;
    const openUpwards = spaceBelow < C.MIN_PANEL_HEIGHT && spaceAbove > spaceBelow;
    if (openUpwards) {
      this.panelTop = null;
      this.panelBottom = window.innerHeight - rect.top + C.PANEL_GAP;
      this.panelMaxHeight = Math.max(0, Math.min(C.PANEL_MAX_HEIGHT, spaceAbove));
    }
    else {
      this.panelTop = rect.bottom + C.PANEL_GAP;
      this.panelBottom = null;
      this.panelMaxHeight = Math.max(0, Math.min(C.PANEL_MAX_HEIGHT, spaceBelow));
    }
    this.panelLeft = rect.left;
    this.panelWidth = rect.width;
  }

  // Mirrors nbAutocomplete's outside-click-closes behavior. The panel is a
  // plain descendant of this component's own host element (position: fixed
  // only changes where it's painted, not where it lives in the DOM), so a
  // simple containment check is enough - no portal to reason about.
  @HostListener('document:click', ['$event'])
  onDocumentClick(event: MouseEvent): void {
    if (this.dropdownOpen && !this.el.nativeElement.contains(event.target as Node)) {
      this.closeDropdown();
    }
  }

  // A different width changes where long values wrap.
  @HostListener('window:resize')
  onWindowResize(): void {
    this.autoResize();
  }

  @HostListener('window:scroll')
  @HostListener('window:resize')
  onWindowScrollOrResize(): void {
    if (this.dropdownOpen) {
      this.updatePanelPosition();
      this.cdr.markForCheck(); // OnPush: position/height changed outside any input binding
    }
  }

  selectOption(option: string): void {
    this.input.nativeElement.value = option;
    this.autoResize();
    // the parent gets the chosen value right away (an "Apply Query" right after uses it)
    this.output.emit(option);
    this.ver.emit(true);
    this.closeDropdown();
  }
}
