import { afterEach, describe, expect, it, vi } from 'vitest';
import { DEFAULT_SETUP_URL, WelcomeComponent, WelcomeGuard, setupSettings } from './welcome.component';

const config = (settings: any) => ({ getSettings: (key: string, defaultValue?: any) => settings[key] ?? defaultValue }) as any;
const router = (url = '/', current = '/') => ({
  url: current,
  getCurrentNavigation: () => ({ extractedUrl: { toString: () => url } }),
  parseUrl: (u: string) => ({ redirect: u }),
  navigateByUrl: vi.fn(async () => true),
}) as any;

afterEach(() => {
  localStorage.clear();
  sessionStorage.clear();
});

describe('the welcome page of a new installation (config.json "setup")', () => {
  it('setupSettings: off without "setup"; the url of the wizard, or the default one', () => {
    expect(setupSettings(config({}))).toEqual({ enabled: false, url: DEFAULT_SETUP_URL });
    expect(setupSettings(config({ setup: { enabled: true, url: 'http://127.0.0.1:5000/' } }))).toEqual({ enabled: true, url: 'http://127.0.0.1:5000/' });
    expect(setupSettings(config({ setup: { enabled: 'yes', url: 'javascript:alert(1)' } }))).toEqual({ enabled: false, url: DEFAULT_SETUP_URL });
  });

  it('the guard: the welcome page first, the page asked remembered; once done (or without setup) the home page', () => {
    expect(new WelcomeGuard(config({}), router()).canMatch()).toBe(true);
    const guard = new WelcomeGuard(config({ setup: { enabled: true } }), router('/?mode=advanced'));
    expect(guard.canMatch()).toEqual({ redirect: '/welcome' });
    expect(sessionStorage.getItem('qe.welcomeReturn')).toBe('/?mode=advanced');
    localStorage.setItem('qe.welcomeDone', 'true');
    expect(guard.canMatch()).toBe(true);
  });

  it('the guard: a link of the menu followed from the welcome page opens that page, and the welcome page is done', () => {
    sessionStorage.setItem('qe.welcomeReturn', '/cache');
    const guard = new WelcomeGuard(config({ setup: { enabled: true } }), router('/status-log', '/welcome'));
    expect(guard.canMatch()).toBe(true);
    expect(localStorage.getItem('qe.welcomeDone')).toBe('true');
    expect(sessionStorage.getItem('qe.welcomeReturn')).toBeNull();
  });

  it('Start: remembered in the browser, back to the page asked; Log in: the login, then that page', () => {
    const r = router();
    const session = { authEnabled: true, login: vi.fn() } as any;
    sessionStorage.setItem('qe.welcomeReturn', '/?mode=advanced');
    const component = new WelcomeComponent(config({ setup: { enabled: true } }), session, r);
    component.use();
    expect(r.navigateByUrl).toHaveBeenCalledWith('/?mode=advanced');
    expect(localStorage.getItem('qe.welcomeDone')).toBe('true');
    component.login();
    expect(session.login).toHaveBeenCalledWith('/');
  });

  it('opened without "setup.enabled": to the home page', () => {
    const r = router();
    new WelcomeComponent(config({}), { authEnabled: false } as any, r);
    expect(r.navigateByUrl).toHaveBeenCalledWith('/');
  });
});
