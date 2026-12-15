import { describe, expect, it } from 'vitest';
import { of, throwError } from 'rxjs';
import { ConfigService } from './config.service';

async function loaded(settings: any) {
  const service = new ConfigService({ get: () => of(settings) } as any);
  await service.init('./assets/config.json');
  return service;
}

describe('ConfigService', () => {
  it('init loads the settings; no key returns them all', async () => {
    const service = await loaded({ a: 1 });
    expect(service.getSettings()).toEqual({ a: 1 });
    expect(service.getSettings([])).toEqual({ a: 1 });
  });

  it('dotted keys and arrays walk nested settings', async () => {
    const service = await loaded({ auth: { realm: 'r' } });
    expect(service.getSettings('auth.realm')).toBe('r');
    expect(service.getSettings(['auth', 'realm'])).toBe('r');
  });

  it('missing key: default value, or an error without one', async () => {
    const service = await loaded({ fontScale: 0 });
    expect(service.getSettings('fontScale', 1)).toBe(0); // falsy but present
    expect(service.getSettings('defaultTheme', 'system')).toBe('system');
    expect(service.getSettings('graphqlUrl', null)).toBe(null);
    expect(() => service.getSettings('missing')).toThrow(/missing/);
  });

  it('init rejects when neither the file nor the template can be loaded', async () => {
    const service = new ConfigService({ get: () => throwError(() => new Error('404')) } as any);
    await expect(service.init()).rejects.toBe('Endpoint unreachable!');
    await expect(service.init('./assets/config.json', null)).rejects.toBe('Endpoint unreachable!');
  });

  it('config.json missing (a new installation): the settings of the template', async () => {
    const warn = console.warn;
    console.warn = () => { };
    try {
      const asked: string[] = [];
      const http: any = { get: (url: string) => { asked.push(url); return url.endsWith('config.json') ? throwError(() => new Error('404')) : of({ setup: { enabled: true } }); } };
      const service = new ConfigService(http);
      await service.init();
      expect(asked).toEqual(['./assets/config.json', './assets/config.template.json']);
      expect(service.getSettings('setup.enabled')).toBe(true);
      expect(service.fromTemplate).toBe(true);
    } finally {
      console.warn = warn;
    }
  });
});
