import { useActions, useValues } from 'kea'

import { LemonBanner, Link } from '@posthog/lemon-ui'

import { preflightLogic } from 'lib/logic/preflightLogic'
import { organizationLogic } from 'scenes/organizationLogic'
import { urls } from 'scenes/urls'

import { maxGlobalLogic } from '../maxGlobalLogic'

export function AILiabilityNotice(): JSX.Element | null {
    const { shouldShowLiabilityNotice } = useValues(maxGlobalLogic)
    const { dismissLiabilityNotice } = useActions(maxGlobalLogic)
    const { isAdminOrOwner } = useValues(organizationLogic)

    const { preflight } = useValues(preflightLogic)
    const provider = preflight?.self_managed_ai_provider

    if (provider === null) {
        return (
            <div className="mb-2 max-w-160 w-full px-3">
                <LemonBanner type="info">
                    未配置模型。仍可查看历史对话，用 /事件 7天 查趋势，或用 /对比 7天 比较最近两周。
                </LemonBanner>
            </div>
        )
    }

    if (provider && preflight?.self_managed_ai_demo) {
        return (
            <div className="max-w-160 w-full px-3">
                <LemonBanner type="info">
                    事件统计来自当前项目。中文对话只演示固定回复，不会发送给外部模型。
                </LemonBanner>
            </div>
        )
    }

    if (!shouldShowLiabilityNotice) {
        return null
    }

    if (provider) {
        return (
            <div className="mb-2 max-w-160 w-full px-3">
                <LemonBanner type="ai" onClose={dismissLiabilityNotice}>
                    <span>{`事件趋势和两周对比在本地查询。普通对话会将消息、近期对话和项目记忆发送给 ${provider}。用 /分析 7天 并换行提问，可只分享问题和每日汇总。`}</span>
                    {isAdminOrOwner && (
                        <Link className="ml-1" to={urls.settings('organization-details', 'organization-ai-consent')}>
                            管理 AI 设置
                        </Link>
                    )}
                </LemonBanner>
            </div>
        )
    }

    return (
        <div className="flex flex-col mb-2 max-w-160 w-full px-3">
            <LemonBanner type="ai" onClose={dismissLiabilityNotice}>
                PostHog AI uses third-party LLM providers (Alphabet, Anthropic, Microsoft, and OpenAI). Your data will
                not be used for training third-party models.
                {isAdminOrOwner && (
                    <>
                        {' '}
                        If you'd rather disable this feature,{' '}
                        <Link to={urls.settings('organization-details', 'organization-ai-consent')}>
                            manage AI settings
                        </Link>
                        .
                    </>
                )}{' '}
                <Link to="https://posthog.com/docs/posthog-ai/faq" target="_blank">
                    Learn more
                </Link>
            </LemonBanner>
        </div>
    )
}
