import { useActions, useValues } from 'kea'

import { IconChevronLeft, IconChevronRight, IconDownload, IconRefresh } from '@posthog/icons'
import { LemonBanner, LemonButton, LemonTable, Spinner } from '@posthog/lemon-ui'

import { downloadBlob } from 'lib/components/ExportButton/exporter'
import { dayjs } from 'lib/dayjs'
import { getAppContext } from 'lib/utils/getAppContext'
import { BillingNoAccess } from 'scenes/billing/BillingNoAccess'
import { organizationLogic } from 'scenes/organizationLogic'

import { localBillingLogic } from './localBillingLogic'

const currency = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'CNY', currencyDisplay: 'code' })
const accessMessage = 'Only organization admins and owners can view event costs.'

export function LocalBilling(): JSX.Element {
    const { currentOrganization, isAdminOrOwner } = useValues(organizationLogic)
    const logic = localBillingLogic({ organizationId: isAdminOrOwner ? (currentOrganization?.id ?? null) : null })
    const { month, statement, error } = useValues(logic)
    const { loadStatement } = useActions(logic)

    if (!currentOrganization) {
        return <Spinner className="text-3xl mx-auto my-8" />
    }
    if (!isAdminOrOwner || error === 'denied') {
        return <BillingNoAccess reason={accessMessage} />
    }

    const context = getAppContext()?.self_managed_billing
    const subscription = context?.organization_id === currentOrganization.id ? context : undefined
    const date = dayjs.utc(month, 'YYYY-MM')
    const names = new Map(currentOrganization.teams.map((team) => [team.id, team.name]))
    const usage = Object.entries(statement?.events_by_team ?? {})
        .map(([id, events]) => ({ id, name: names.get(Number(id)) ?? `Environment #${id}`, events }))
        .sort((a, b) => b.events - a.events || a.name.localeCompare(b.name))

    return (
        <div className="flex flex-col gap-4" data-attr="self-managed-billing">
            <div>
                <h1>Billing &amp; usage</h1>
                <p className="text-secondary mb-0">
                    This self-managed installation estimates costs from retained events. It never collects payments.
                </p>
            </div>
            {subscription && (
                <div className="flex flex-wrap items-center justify-between gap-3 border rounded p-4">
                    <div>
                        <h2 className="text-base mb-1">Organization subscription</h2>
                        <div className="flex flex-wrap items-baseline gap-x-2">
                            <strong>{subscription.plan ?? 'Deployment defaults'}</strong>
                            <span className="text-secondary">
                                {subscription.state === 'default' && 'No plan assigned'}
                                {subscription.state === 'active' &&
                                    (subscription.ends_on ? `Active through ${subscription.ends_on} (UTC)` : 'Active')}
                                {subscription.state === 'scheduled' && `Starts ${subscription.starts_on} (UTC)`}
                                {subscription.state === 'expired' && `Expired on ${subscription.ends_on} (UTC)`}
                                {subscription.state === 'cancelled' && 'Canceled'}
                            </span>
                        </div>
                    </div>
                    {subscription.operator && (
                        <LemonButton
                            to="/platform/"
                            type="secondary"
                            disableClientSideRouting
                            targetBlank
                            data-attr="open-platform-console"
                        >
                            Platform console
                        </LemonButton>
                    )}
                </div>
            )}
            <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                    <LemonButton
                        icon={<IconChevronLeft />}
                        aria-label="Previous month"
                        type="secondary"
                        onClick={() => loadStatement(date.subtract(1, 'month').format('YYYY-MM'))}
                    />
                    <strong aria-live="polite">{month && date.format('MMMM YYYY [UTC]')}</strong>
                    <LemonButton
                        icon={<IconChevronRight />}
                        aria-label="Next month"
                        type="secondary"
                        disabledReason={!date.isBefore(dayjs.utc(), 'month') && 'This is the current month'}
                        onClick={() => loadStatement(date.add(1, 'month').format('YYYY-MM'))}
                    />
                </div>
                <div className="flex items-center gap-2">
                    <LemonButton
                        type="secondary"
                        icon={<IconRefresh />}
                        loading={!statement && !error}
                        onClick={() => loadStatement(month)}
                    >
                        {error ? 'Try again' : 'Refresh'}
                    </LemonButton>
                    {statement && (
                        <LemonButton
                            type="secondary"
                            icon={<IconDownload />}
                            data-attr="download-event-estimate"
                            onClick={() =>
                                downloadBlob(
                                    new Blob([JSON.stringify(statement, null, 2)], { type: 'application/json' }),
                                    `event-estimate-${month}.json`
                                )
                            }
                        >
                            Download JSON
                        </LemonButton>
                    )}
                </div>
            </div>
            {error ? (
                <LemonBanner type="error">
                    {error === 'throttled'
                        ? 'Too many estimates requested. Wait a minute before trying again.'
                        : 'Couldn’t load event usage. Try again in a moment.'}
                </LemonBanner>
            ) : statement ? (
                <>
                    <dl className="flex flex-wrap gap-x-12 gap-y-4 my-0 border rounded p-4">
                        <div>
                            <dt className="text-secondary">Estimated event cost</dt>
                            <dd className="text-2xl font-semibold tabular-nums m-0">
                                {currency.format(statement.amount_fen / 100)}
                            </dd>
                        </div>
                        <div>
                            <dt className="text-secondary">Events</dt>
                            <dd className="text-2xl font-semibold tabular-nums m-0">
                                {statement.events.toLocaleString('en-US')}
                            </dd>
                        </div>
                        <div>
                            <dt className="text-secondary">Rate per million events</dt>
                            <dd className="text-2xl font-semibold tabular-nums m-0">
                                {currency.format(statement.price_fen_per_million / 100)}
                            </dd>
                        </div>
                    </dl>
                    <div>
                        <h2>Events by environment</h2>
                        <p className="text-secondary">
                            Each event ID counts once per environment per UTC day. Counts exclude AI events and certain
                            system events. Late arrivals and deleted events can change the estimate.
                        </p>
                        <LemonTable
                            key={month}
                            rowKey="id"
                            dataSource={usage}
                            pagination={usage.length > 20 ? { pageSize: 20 } : undefined}
                            emptyState="No environments in this organization."
                            columns={[
                                { title: 'Environment', dataIndex: 'name' },
                                { title: 'ID', dataIndex: 'id' },
                                {
                                    title: 'Events',
                                    align: 'right',
                                    render: (_, row) => (
                                        <span className="tabular-nums">{row.events.toLocaleString('en-US')}</span>
                                    ),
                                },
                            ]}
                        />
                    </div>
                </>
            ) : (
                <div className="flex items-center gap-2 my-4" role="status">
                    <Spinner />
                    Calculating event usage…
                </div>
            )}
        </div>
    )
}
