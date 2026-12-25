import { expectLogic } from 'kea-test-utils'

import { ApiError } from 'lib/api'
import { dayjs } from 'lib/dayjs'

import { initKeaTests } from '~/test/init'

import * as api from './generated/api'
import type { LocalStatementApi } from './generated/api.schemas'
import { localBillingLogic } from './localBillingLogic'

const organizationId = 'ef985557-cf9e-4542-b849-aee20d01a23e'

function estimate(month: string): LocalStatementApi {
    const start = dayjs.utc(month, 'YYYY-MM')
    return {
        organization_id: organizationId,
        start: start.toISOString(),
        end_exclusive: start.add(1, 'month').toISOString(),
        events_by_team: { 23: 1500000 },
        events: 1500000,
        price_fen_per_million: 100,
        amount_fen: 150,
        currency: 'CNY',
    }
}

describe('localBillingLogic', () => {
    beforeEach(() => initKeaTests())
    afterEach(() => jest.restoreAllMocks())

    it('never asks for usage without administrator access', () => {
        const retrieve = jest.spyOn(api, 'localBillingStatementRetrieve')
        const logic = localBillingLogic({ organizationId: null })
        logic.mount()
        logic.actions.loadStatement('2025-02')
        expect(retrieve).not.toHaveBeenCalled()
        logic.unmount()
    })

    it('cancels stale queries and ignores late results even if the transport delivers them', async () => {
        let resolveFirst!: (statement: LocalStatementApi) => void
        const first = new Promise<LocalStatementApi>((resolve) => {
            resolveFirst = resolve
        })
        const retrieve = jest
            .spyOn(api, 'localBillingStatementRetrieve')
            .mockReturnValueOnce(first)
            .mockResolvedValueOnce(estimate('2025-01'))
        const logic = localBillingLogic({ organizationId })
        const current = dayjs.utc().format('YYYY-MM')
        logic.mount()
        expect(retrieve).toHaveBeenCalledWith(organizationId, { month: current }, expect.anything())
        logic.actions.loadStatement('2025-01')
        expect(retrieve.mock.calls[0][2]?.signal?.aborted).toBe(true)
        resolveFirst(estimate(current))
        await expectLogic(logic)
            .toFinishAllListeners()
            .toMatchValues({
                month: '2025-01',
                statement: estimate('2025-01'),
                error: null,
            })
        logic.unmount()
        expect(retrieve.mock.calls[1][2]?.signal?.aborted).toBe(true)
    })

    it.each([
        [403, 'denied'],
        [429, 'throttled'],
        [500, 'unavailable'],
    ] as const)('hides the previous result when the next request returns %s', async (status, error) => {
        jest.spyOn(api, 'localBillingStatementRetrieve')
            .mockImplementationOnce(async (_, { month }) => estimate(month))
            .mockRejectedValueOnce(new ApiError('Server detail', status))
            .mockResolvedValueOnce(estimate('2025-01'))
        const logic = localBillingLogic({ organizationId })
        logic.mount()
        await expectLogic(logic).toFinishAllListeners()
        expect(logic.values.statement?.amount_fen).toBe(150)
        await expectLogic(logic, () => logic.actions.loadStatement('2025-01'))
            .toFinishAllListeners()
            .toMatchValues({ statement: null, error })
        await expectLogic(logic, () => logic.actions.loadStatement('2025-01'))
            .toFinishAllListeners()
            .toMatchValues({ statement: estimate('2025-01'), error: null })
        logic.unmount()
    })

    it.each([{ organization_id: 'other' }, { start: '2000-01-01T00:00:00Z' }])(
        'does not display a result with mismatched scope %o',
        async (override) => {
            jest.spyOn(api, 'localBillingStatementRetrieve').mockImplementationOnce(async (_, { month }) => ({
                ...estimate(month),
                ...override,
            }))
            const logic = localBillingLogic({ organizationId })
            logic.mount()
            await expectLogic(logic).toFinishAllListeners().toMatchValues({ statement: null, error: 'unavailable' })
            logic.unmount()
        }
    )
})
