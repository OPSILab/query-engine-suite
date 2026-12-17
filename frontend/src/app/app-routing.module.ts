import { ExtraOptions, RouterModule, Routes } from '@angular/router';
import { NgModule } from '@angular/core';

import { HomeComponent } from './home/home.component';
import { AuthLoginComponent } from './auth/login/auth-login.component';
import { AuthCallbackComponent } from './auth/callback/auth-callback.component';
import { AuthLogoutComponent } from './auth/logout/auth-logout.component';
import { AuthGuard } from './auth/services/auth.guard';
import { StatusLogComponent } from './status-log/status-log.component';
import { LoggedInGuard } from './auth/services/logged-in.guard';
import { SourceConnectorComponent } from './source-connector/source-connector.component';
import { CacheComponent } from './cache/cache.component';
import { ConfigurationComponent } from './configuration/configuration.component';
import { WelcomeComponent, WelcomeGuard } from './welcome/welcome.component';
import { ChangelogComponent } from './changelog/changelog.component';
import { PluginsComponent } from './plugins/plugins.component';

export const routes: Routes = [
  // before '' (an empty path is tried for every url: its WelcomeGuard would send /welcome to itself)
  { path: 'welcome', component: WelcomeComponent },
  // a new installation (config.json "setup.enabled"): the welcome page first, once per browser (WelcomeGuard)
  {
    path: '',
    component: HomeComponent,
    canMatch: [WelcomeGuard],
    canActivate: [AuthGuard],
  },
  // The failed requests of the Source-Connector: no AuthGuard, readable without logging in (the Query-Engine hides
  // the header values unless the user is an administrator)
  {
    path: 'status-log',
    component: StatusLogComponent,
  },
  // What can be seen of the configuration of the Source-Connector (nothing secret): no AuthGuard, like the status log
  {
    path: 'configuration',
    component: ConfigurationComponent,
  },
  // The plugins of the Source-Connector (GET /api/config, nothing secret): no AuthGuard, like the configuration
  {
    path: 'plugins',
    component: PluginsComponent,
  },
  // Logged users only (hidden from the menu otherwise): the management of the Source-Connector and of the cache
  {
    path: 'source-connector',
    component: SourceConnectorComponent,
    canActivate: [LoggedInGuard],
  },
  {
    path: 'cache',
    component: CacheComponent,
    canActivate: [LoggedInGuard],
  },
  // The Keycloak login: /keycloak-auth (to Keycloak), /keycloak-auth/callback (back from it), /keycloak-auth/logout
  // the changes of the suite week by week (assets/changelog): no guard, no request to the backends
  { path: 'changelog', component: ChangelogComponent },
  { path: 'keycloak-auth', component: AuthLoginComponent },
  { path: 'keycloak-auth/callback', component: AuthCallbackComponent },
  { path: 'keycloak-auth/logout', component: AuthLogoutComponent },
  { path: '**', redirectTo: '' },
];

const config: ExtraOptions = {
  useHash: false,
};

@NgModule({
  imports: [RouterModule.forRoot(routes, config)],
  exports: [RouterModule],
})
export class AppRoutingModule {
}
