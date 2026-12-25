import '@testing-library/jest-dom'

import { cleanup, render, screen } from '@testing-library/react'
import { Provider } from 'kea'
import { router } from 'kea-router'
import { expectLogic } from 'kea-test-utils'

import { OrganizationMembershipLevel } from 'lib/constants'
import { preflightLogic } from 'lib/logic/preflightLogic'
import { organizationLogic } from 'scenes/organizationLogic'
import { urls } from 'scenes/urls'

import { initKeaTests } from '~/test/init'

import { BillingScene } from './BillingScene'

describe('BillingScene', () => {
    beforeEach(async () => {
        initKeaTests()
        await expectLogic(preflightLogic).toFinishAllListeners()
    })

    afterEach(() => {
        cleanup()
        jest.restoreAllMocks()
    })

    it.each([
        { cloud: true, selfManaged: false, expected: 'cloud' },
        { cloud: false, selfManaged: true, expected: 'local' },
        { cloud: false, selfManaged: false, expected: 'home' },
    ])('routes billing to $expected only once', ({ cloud, selfManaged, expected }) => {
        preflightLogic.actions.loadPreflightSuccess({
            ...preflightLogic.values.preflight!,
            cloud,
            is_debug: false,
            self_managed_billing: selfManaged,
        })
        organizationLogic.actions.loadCurrentOrganizationSuccess({
            ...organizationLogic.values.currentOrganization!,
            membership_level: OrganizationMembershipLevel.Member,
        })
        const replace = jest.spyOn(router.actions, 'replace')
        const page = (): JSX.Element => (
            <Provider>
                <BillingScene>
                    <div>Hosted billing</div>
                </BillingScene>
            </Provider>
        )
        const { rerender } = render(page())
        rerender(page())

        expect(!!screen.queryByText('Hosted billing')).toBe(expected === 'cloud')
        expect(!!screen.queryByText(/Only organization admins and owners/)).toBe(expected === 'local')
        expect(replace).toHaveBeenCalledTimes(expected === 'home' ? 1 : 0)
        if (expected === 'home') {
            expect(replace).toHaveBeenCalledWith(urls.default())
        }
    })
})
