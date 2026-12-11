import { useState } from 'react'
import { domains, pageInfo, workspaceHref, type Domain, type Page, type RouteScope } from './workspaceRoutes'
import { setLocale, useI18n } from './i18n'
import { invokeAction } from './interaction'

const workspaceDomains = Object.keys(domains) as Domain[]

export function WorkspaceShell({ page, scope, enabled }: {
  page: Page; scope: RouteScope; enabled: (page: Page) => boolean
}) {
  const info = pageInfo[page]
  const { t } = useI18n()
  const [collapsePreference, collapse] = useState<boolean>()
  const collapsed = collapsePreference ?? info.domain === 'world'
  const toggleLabel = t(collapsed ? 'nav.expand' : 'nav.collapse')
  const secondary = Object.entries(pageInfo).filter(([, candidate]) => candidate.domain === info.domain) as [Page, typeof info][]
  return <aside className="shell-rail" data-collapsed={collapsed}>
    <button type="button" className="rail-toggle" aria-label={toggleLabel} title={toggleLabel}
      aria-expanded={!collapsed} onClick={() => collapse(!collapsed)}>☰</button>
    <nav aria-label={t('nav.primary')}>
      {workspaceDomains.map((domain) => {
        const { label, icon, first } = domains[domain]
        return <a key={domain} href={workspaceHref(first, scope)}
          aria-label={t(label)} title={collapsed ? t(label) : undefined}
          aria-current={info.domain === domain ? 'true' : undefined}>
          <span className="rail-icon" aria-hidden="true">{icon}</span>
          {!collapsed && <span>{t(label)}</span>}
        </a>
      })}
    </nav>
    {!collapsed && secondary.length > 1 && <nav className="shell-secondary" aria-label={t('nav.secondary')}>
      {secondary.map(([id, item]) => enabled(id) || id === page
        ? <a key={id} href={workspaceHref(id, scope)} aria-current={id === page ? 'page' : undefined}>{t(item.label)}</a>
        : <span key={id} aria-disabled="true" title={t('shell.noCapability')}>{t(item.label)}</span>)}
    </nav>}
  </aside>
}

export function WorkspaceBreadcrumb({ page }: { page: Page }) {
  const { t } = useI18n()
  const info = pageInfo[page]
  const domain = domains[info.domain]
  return <nav className="workspace-breadcrumb" aria-label={t('nav.breadcrumb')}>
    <span>{t(domain.label)}</span>
    {domain.label !== info.label && <><span aria-hidden="true">/</span><b aria-current="page">{t(info.label)}</b></>}
  </nav>
}

export function LocaleSelect({ settings = false }: { settings?: boolean }) {
  const { t, locale } = useI18n()
  return <select className="studio-locale" aria-label={t(settings ? 'settings.interface' : 'shell.language')} value={locale}
    onChange={(event) => setLocale(event.currentTarget.value === 'zh-CN' ? 'zh-CN' : 'en-US')}>
    <option value="en-US" lang="en">English</option>
    <option value="zh-CN" lang="zh-CN">简体中文</option>
  </select>
}

export function StudioSettings() {
  const { t } = useI18n()
  return <section className="workspace-content studio-settings">
    <h1>{t('nav.settings')}</h1>
    <section>
      <h2>{t('settings.languageRegion')}</h2>
      <p>{t('settings.localeHint')}</p>
      <LocaleSelect settings />
      <button type="button" onClick={() => setLocale('browser')}>{t('settings.browserLanguage')}</button>
    </section>
    <section>
      <h2>{t('settings.navigation')}</h2>
      <button type="button" onClick={() => invokeAction('studio.navigation.open')}>{t('settings.navigation')}</button>
    </section>
    <section>
      <h2>{t('settings.keymap')}</h2>
      <button type="button" onClick={() => invokeAction('studio.keymap.open')}>{t('settings.keymap')}</button>
    </section>
    <section>
      <h2>{t('settings.connections')}</h2>
      <p>{t('settings.connectionHint')}</p>
      <a href={workspaceHref('administration')}>{t('nav.connections')}</a>
    </section>
  </section>
}
