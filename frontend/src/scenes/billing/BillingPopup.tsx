import { LemonDialog } from 'lib/lemon-ui/LemonDialog'

import { Billing } from './Billing'
import { BillingScene } from './BillingScene'

export type BillingPopupProps = {
    title?: string
    description?: string
}

export function openBillingPopupModal({
    title = 'Unlock premium features',
    description,
}: BillingPopupProps = {}): void {
    LemonDialog.open({
        title: title,
        description: description,
        content: (
            <BillingScene>
                <Billing />
            </BillingScene>
        ),
        width: 800,
        primaryButton: {
            children: 'Maybe later...',
            type: 'secondary',
        },
    })
}
