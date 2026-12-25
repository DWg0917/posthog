import { MOCK_DEFAULT_ORGANIZATION, MOCK_DEFAULT_TEAM } from 'lib/api.mock'

import '@testing-library/jest-dom'

import { cleanup, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Provider } from 'kea'

import { OrganizationMembershipLevel } from 'lib/constants'
import { dayjs } from 'lib/dayjs'

import { useMocks } from '~/mocks/jest'
import { initKeaTests } from '~/test/init'

import { LocalBilling } from './LocalBilling'

describe('LocalBilling', () => {
    const originalContext = window.POSTHOG_APP_CONTEXT

    afterEach(() => {
        window.POSTHOG_APP_CONTEXT = originalContext
        cleanup()
    })

    it('loads the current UTC month, formats fen and keeps unnamed environments separate', async () => {
        const user = userEvent.setup()
        const requests: string[] = []
        useMocks({
            get: {
                '/api/organizations/:organization_id/billing/statement/': ({ request }) => {
                    const url = new URL(request.url)
                    const month = url.searchParams.get('month')!
                    requests.push(url.pathname + url.search)
                    const start = dayjs.utc(month, 'YYYY-MM')
                    return [
                        200,
                        {
                            organization_id: MOCK_DEFAULT_ORGANIZATION.id,
                            start: start.toISOString(),
                            end_exclusive: start.add(1, 'month').toISOString(),
                            events_by_team: { [MOCK_DEFAULT_TEAM.id]: 1500000, 9485: 3 },
                            events: 1500003,
                            price_fen_per_million: 101,
                            amount_fen: 152,
                            currency: 'CNY',
                        },
                    ]
                },
            },
        })
        initKeaTests(true, undefined, undefined, MOCK_DEFAULT_ORGANIZATION)
        window.POSTHOG_APP_CONTEXT = {
            ...window.POSTHOG_APP_CONTEXT!,
            self_managed_billing: {
                organization_id: MOCK_DEFAULT_ORGANIZATION.id,
                plan: 'Example plan',
                state: 'active',
                starts_on: '2026-01-01',
                ends_on: '2026-12-31',
                operator: true,
            },
        }
        render(
            <Provider>
                <LocalBilling />
            </Provider>
        )

        expect(await screen.findByText('CNY 1.52')).toBeInTheDocument()
        expect(screen.getByText('Example plan')).toBeInTheDocument()
        expect(screen.getByText('Active through 2026-12-31 (UTC)')).toBeInTheDocument()
        expect(screen.getByRole('link', { name: /Platform console/ })).toHaveAttribute('href', '/platform/')
        expect(screen.getByText('CNY 1.01')).toBeInTheDocument()
        expect(screen.getByText('1,500,003')).toBeInTheDocument()
        expect(screen.getByText(MOCK_DEFAULT_TEAM.name)).toBeInTheDocument()
        expect(screen.getByText('Environment #9485')).toBeInTheDocument()
        expect(screen.getByLabelText('Next month')).toHaveAttribute('aria-disabled', 'true')

        await user.click(screen.getByRole('button', { name: 'Previous month' }))
        expect(await screen.findByText('CNY 1.52')).toBeInTheDocument()
        expect(screen.getByLabelText('Next month')).toHaveAttribute('aria-disabled', 'false')
        const prefix = `/api/organizations/${MOCK_DEFAULT_ORGANIZATION.id}/billing/statement/?month=`
        expect(requests).toEqual([
            prefix + dayjs.utc().format('YYYY-MM'),
            prefix + dayjs.utc().subtract(1, 'month').format('YYYY-MM'),
        ])
    })

    it('keeps the statement and download off the page for an ordinary member', () => {
        initKeaTests(true, undefined, undefined, {
            ...MOCK_DEFAULT_ORGANIZATION,
            membership_level: OrganizationMembershipLevel.Member,
        })
        render(
            <Provider>
                <LocalBilling />
            </Provider>
        )

        expect(screen.getByText(/Only organization admins and owners/)).toBeInTheDocument()
        expect(screen.queryByText('Estimated event cost')).not.toBeInTheDocument()
        expect(screen.queryByText('Download JSON')).not.toBeInTheDocument()
        expect(screen.queryByText('Platform console')).not.toBeInTheDocument()
    })
})
