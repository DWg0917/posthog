import { useValues } from 'kea'
import { router } from 'kea-router'
import { useEffect } from 'react'

import { Spinner } from '@posthog/lemon-ui'

import { preflightLogic } from 'lib/logic/preflightLogic'
import { urls } from 'scenes/urls'

import { LocalBilling } from 'products/billing/frontend/local/LocalBilling'

export function BillingScene({ children }: { children: JSX.Element }): JSX.Element {
    const { preflight, isCloudOrDev } = useValues(preflightLogic)
    const unavailable = !!preflight && !isCloudOrDev && !preflight.self_managed_billing

    useEffect(() => {
        if (unavailable) {
            router.actions.replace(urls.default())
        }
    }, [unavailable])

    if (!preflight || unavailable) {
        return <Spinner className="text-3xl mx-auto my-8" />
    }

    return preflight.self_managed_billing ? <LocalBilling /> : children
}
