import { MakeLogicType, actions, afterMount, kea, key, listeners, path, props, reducers } from 'kea'

import { ApiError } from 'lib/api'
import { dayjs } from 'lib/dayjs'

import { localBillingStatementRetrieve } from './generated/api'
import type { LocalStatementApi } from './generated/api.schemas'

interface LocalBillingLogicProps {
    organizationId: string | null
}

type StatementError = 'denied' | 'throttled' | 'unavailable'

export interface localBillingLogicValues {
    month: string
    statement: LocalStatementApi | null
    error: StatementError | null
}

export interface localBillingLogicActions {
    loadStatement: (month: string) => { month: string }
    statementReady: (statement: LocalStatementApi) => { statement: LocalStatementApi }
    statementFailed: (error: StatementError) => { error: StatementError }
}

export type localBillingLogicType = MakeLogicType<
    localBillingLogicValues,
    localBillingLogicActions,
    LocalBillingLogicProps,
    { key: string }
>

export const localBillingLogic = kea<localBillingLogicType>([
    props({} as LocalBillingLogicProps),
    key(({ organizationId }) => organizationId ?? 'unavailable'),
    path((key) => ['products', 'billing', 'frontend', 'local', 'localBillingLogic', key]),
    actions({
        loadStatement: (month: string) => ({ month }),
        statementReady: (statement: LocalStatementApi) => ({ statement }),
        statementFailed: (error: StatementError) => ({ error }),
    }),
    reducers({
        month: ['', { loadStatement: (_, { month }) => month }],
        statement: [
            null as LocalStatementApi | null,
            { loadStatement: () => null, statementReady: (_, { statement }) => statement },
        ],
        error: [null as StatementError | null, { loadStatement: () => null, statementFailed: (_, { error }) => error }],
    }),
    listeners(({ actions, cache, props }) => ({
        loadStatement: async ({ month }) => {
            if (!props.organizationId) {
                return
            }
            const controller = new AbortController()
            cache.disposables.add(() => () => controller.abort(), 'statement', { pauseOnPageHidden: false })
            try {
                const statement = await localBillingStatementRetrieve(
                    props.organizationId,
                    { month },
                    { signal: controller.signal }
                )
                if (!controller.signal.aborted) {
                    if (statement.organization_id === props.organizationId && statement.start.slice(0, 7) === month) {
                        actions.statementReady(statement)
                    } else {
                        actions.statementFailed('unavailable')
                    }
                }
            } catch (error) {
                if (!controller.signal.aborted) {
                    const status = error instanceof ApiError ? error.status : null
                    actions.statementFailed(status === 403 ? 'denied' : status === 429 ? 'throttled' : 'unavailable')
                }
            }
        },
    })),
    afterMount(({ actions, props }) => {
        if (props.organizationId) {
            actions.loadStatement(dayjs.utc().format('YYYY-MM'))
        }
    }),
])
