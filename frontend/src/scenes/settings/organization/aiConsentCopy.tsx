import { LemonDialog, LemonDialogProps } from '@posthog/lemon-ui'

import { dayjs } from 'lib/dayjs'
import { Link } from 'lib/lemon-ui/Link'
import { getAppContext } from 'lib/utils/getAppContext'

export function getSelfManagedAIConsent(): string | undefined {
    const provider = getAppContext()?.preflight?.self_managed_ai_provider
    if (provider === undefined) {
        return undefined
    }
    if (!provider) {
        return 'No AI provider is configured. Ask your administrator to configure a provider before enabling AI analysis.'
    }
    return `Regular chat sends messages, recent history, and project memory to ${provider}. This can include information that identifies users. /events runs locally. /analyze shares your question and daily event and distinct ID counts. Review the provider's retention and training policies before enabling AI analysis.`
}

export function getExternalAIProvidersTooltipTitle(): string {
    return `As of ${dayjs().format('MMMM YYYY')}: Alphabet, Anthropic, Microsoft, and OpenAI`
}

export function AIHipaaDisclaimer(): JSX.Element {
    return (
        <span className="block">
            This feature is not HIPAA-compliant and is not intended for the processing of Protected Health Information
            ("PHI"). Any Business Associate Agreement ("BAA") you may have entered into with PostHog does not apply to
            this functionality. You are responsible for ensuring your use complies with applicable laws and regulations.
        </span>
    )
}

export function aiConsentLegalDialogProps({ onConfirm }: { onConfirm: () => void | Promise<void> }): LemonDialogProps {
    const consent = getSelfManagedAIConsent()
    return {
        title: consent ? 'Enable AI analysis for your organization?' : 'The legal bits',
        maxWidth: '65ch',
        shouldAwaitSubmit: true,
        content: consent ?? (
            <div className="flex flex-col gap-2">
                <p className="mb-0">
                    If your org requires a Data Processing Agreement (DPA) for compliance (and your existing DPA doesn't
                    already cover AI subprocessors),{' '}
                    <Link to="https://posthog.com/dpa" target="_blank">
                        you can get a fresh DPA here
                    </Link>
                    .
                </p>
                <AIHipaaDisclaimer />
            </div>
        ),
        primaryButton: {
            children: 'Enable AI analysis',
            'data-attr': 'ai-consent-legal-confirm',
            onClick: () => onConfirm(),
        },
        secondaryButton: {
            children: 'Cancel',
            'data-attr': 'ai-consent-legal-cancel',
        },
    }
}

export function openAIConsentLegalDialog(args: { onConfirm: () => void | Promise<void> }): void {
    LemonDialog.open(aiConsentLegalDialogProps(args))
}
