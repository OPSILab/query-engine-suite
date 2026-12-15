import { EnvironmentProviders, Injectable, inject, provideAppInitializer } from '@angular/core';
import { HttpClient } from '@angular/common/http';

/**
 * Drop-in replacement for `ConfigService` from `@ngx-config/core`.
 *
 * Why this exists: `@ngx-config` was abandoned at v9 and its peer deps are
 * hard-pinned to `@angular/* >=9.0.0 <10.0.0`, so it blocks every `ng update`
 * past Angular 9 (and Angular 13 drops ViewEngine libraries entirely, so
 * `--force` would only have bought one version). The library did exactly two
 * things - fetch a JSON file from an APP_INITIALIZER, and expose it through
 * `getSettings()` - both reproduced here.
 *
 * `getSettings()` keeps the original semantics on purpose, including the
 * parts that are easy to trip over:
 *  - no key (or `[]`) returns the whole settings object, which is what
 *    BeopenAPIService relies on (`getSettings().queryEngineBaseUrl`);
 *  - a dotted string or a string[] walks nested keys;
 *  - a missing key with no `defaultValue` THROWS rather than returning
 *    undefined. TokenInterceptor would hit this on every request if the
 *    config hadn't loaded yet - it doesn't, because it short-circuits
 *    `/assets/` URLs (which is what the config request itself is) before
 *    ever calling getSettings.
 */
@Injectable({ providedIn: 'root' })
export class ConfigService {

  private settings: any;

  constructor(private readonly http: HttpClient) { }

  /** True when assets/config.json is missing and the settings are those of assets/config.template.json. */
  fromTemplate = false;

  /**
   * Loads the settings from `endpoint`; when it can not be loaded (a new installation, where config.json is not made
   * yet) from `fallback`, the template, so that the app opens (its welcome page points to the guided setup).
   */
  init(endpoint: string = './assets/config.json', fallback: string | null = './assets/config.template.json'): Promise<any> {
    const load = (url: string) => new Promise<any>((resolve, reject) => {
      this.http.get(url).subscribe({ next: resolve, error: reject });
    });
    return load(endpoint).then(
      (res: any) => this.settings = res,
      () => {
        if (!fallback) throw 'Endpoint unreachable!';
        return load(fallback).then((res: any) => {
          console.warn(`${endpoint} not found: the settings of ${fallback} are used (make config.json with the guided setup, or from the template)`);
          this.fromTemplate = true;
          return this.settings = res;
        }, () => { throw 'Endpoint unreachable!'; });
      });
  }

  getSettings(key?: string | string[], defaultValue?: any): any {
    if (!key || (Array.isArray(key) && !key[0])) {
      return this.settings;
    }

    const paths: string[] = !Array.isArray(key) ? key.split('.') : key;
    let result = paths.reduce((acc: any, current: string) => acc && acc[current], this.settings);

    if (result === undefined) {
      result = defaultValue;

      if (result === undefined) {
        throw new Error(`No setting found with the specified key [${paths.join('/')}]!`);
      }
    }

    return result;
  }
}

/**
 * Replaces `ConfigModule.forRoot({ provide: ConfigLoader, ... })` in AppModule.
 * Runs as an app initializer, so assets/config.json is guaranteed to be loaded
 * before AppComponent's constructor runs `oauthStrategy.setOptions(...)`.
 *
 * (provideAppInitializer is the Angular 19+ replacement for the deprecated
 * APP_INITIALIZER multi-provider; the callback runs in an injection context,
 * which is why inject() works here.)
 */
export const CONFIG_PROVIDERS: EnvironmentProviders[] = [
  provideAppInitializer(() => inject(ConfigService).init('./assets/config.json', './assets/config.template.json')),
];
