import { Component, ChangeDetectionStrategy, Injectable } from '@angular/core';
import { Router, UrlTree } from '@angular/router';
import { ConfigService } from '../services/config.service';
import { SessionService } from '../services/session.service';

/** config.json "setup": { "enabled": true, "url": "http://127.0.0.1:4999/" } - the welcome page of a new installation. */
export interface SetupSettings {
  enabled: boolean;
  url: string;
}

const DONE_KEY = 'qe.welcomeDone';
const RETURN_KEY = 'qe.welcomeReturn';
export const DEFAULT_SETUP_URL = 'http://127.0.0.1:4999/';

export function setupSettings(config: ConfigService): SetupSettings {
  const setup = config.getSettings('setup', null);
  const url = setup && typeof setup.url === 'string' && /^https?:\/\//.test(setup.url) ? setup.url : DEFAULT_SETUP_URL;
  return { enabled: !!setup && setup.enabled === true, url };
}

/** The welcome page seen: not shown again in this browser; the page asked before it forgotten. */
function markWelcomeDone(): void {
  try {
    localStorage.setItem(DONE_KEY, 'true');
    sessionStorage.removeItem(RETURN_KEY);
  } catch {
    // shown again next time
  }
}

function welcomeDone(): boolean {
  try {
    return localStorage.getItem(DONE_KEY) === 'true';
  } catch {
    return false;
  }
}

/**
 * The home page, the first time in this browser with config.json "setup.enabled": the welcome page first (before
 * any page that asks the backends, and before the login). The page asked is opened after it. Its route has the
 * empty path, tried for every url: every page goes through it. A link followed from the welcome page (the menu on
 * the left) counts as done: the page chosen is opened, not the welcome page again.
 */
@Injectable({ providedIn: 'root' })
export class WelcomeGuard {
  constructor(private config: ConfigService, private router: Router) { }

  canMatch(): boolean | UrlTree {
    if (!setupSettings(this.config).enabled || welcomeDone()) return true;
    if (this.router.url.startsWith('/welcome')) {
      markWelcomeDone();
      return true;
    }
    try {
      const asked = this.router.getCurrentNavigation()?.extractedUrl.toString();
      if (asked && asked !== '/' && !asked.startsWith('/welcome')) sessionStorage.setItem(RETURN_KEY, asked);
    } catch {
      // not remembered: the home page after the welcome
    }
    return this.router.parseUrl('/welcome');
  }
}

/**
 * /welcome: a new installation (config.json "setup.enabled") - the guided setup (setup.cmd / setup.sh on the
 * computer of the suite), the login, or the suite. No request to the backends from here. Shown once per browser
 * (any of the buttons); /welcome opens it again. Without "setup.enabled": the home page.
 */
@Component({
  selector: 'app-welcome',
  templateUrl: './welcome.component.html',
  styleUrls: ['../shared/admin-page.scss', './welcome.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class WelcomeComponent {
  readonly setup: SetupSettings;
  readonly localSetup: boolean;

  constructor(config: ConfigService, public session: SessionService, private router: Router) {
    this.setup = setupSettings(config);
    // the wizard listens on the computer of the suite only: its link works when the page is opened there
    this.localSetup = ['localhost', '127.0.0.1', '[::1]'].includes(location.hostname);
    if (!this.setup.enabled) void this.router.navigateByUrl('/');
  }

  private done(): string {
    try {
      localStorage.setItem(DONE_KEY, 'true');
      const back = sessionStorage.getItem(RETURN_KEY);
      sessionStorage.removeItem(RETURN_KEY);
      return back || '/';
    } catch {
      return '/';
    }
  }

  login(): void {
    this.session.login(this.done());
  }

  use(): void {
    void this.router.navigateByUrl(this.done());
  }
}
