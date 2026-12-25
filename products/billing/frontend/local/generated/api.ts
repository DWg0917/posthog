import { apiMutator } from '../../../../../frontend/src/lib/api-orval-mutator'
/**
 * Auto-generated from the Django backend OpenAPI schema.
 * To modify these types, update the Django serializers or views, then run:
 *   hogli build:openapi
 * Questions or issues? #team-devex on Slack
 *
 * PostHog API - generated
 * OpenAPI spec version: 1.0.0
 */
import type {
    LocalBillingListParams,
    LocalBillingStatementRetrieveParams,
    LocalOverviewApi,
    LocalStatementApi,
    PaginatedLocalBillingProjectListApi,
} from './api.schemas'

export const getLocalBillingOverviewRetrieveUrl = (organizationId: string) => {
    return `/api/organizations/${organizationId}/billing/`
}

/**
 * List the products included in this installation.
 */
export const localBillingOverviewRetrieve = async (
    organizationId: string,
    options?: RequestInit
): Promise<LocalOverviewApi> => {
    return apiMutator<LocalOverviewApi>(getLocalBillingOverviewRetrieveUrl(organizationId), {
        ...options,
        method: 'GET',
    })
}

export const getLocalBillingListUrl = (organizationId: string, params?: LocalBillingListParams) => {
    const normalizedParams = new URLSearchParams()

    Object.entries(params || {}).forEach(([key, value]) => {
        if (value !== undefined) {
            normalizedParams.append(key, value === null ? 'null' : String(value))
        }
    })

    const stringifiedParams = normalizedParams.toString()

    return stringifiedParams.length > 0
        ? `/api/organizations/${organizationId}/billing/projects/?${stringifiedParams}`
        : `/api/organizations/${organizationId}/billing/projects/`
}

/**
 * List the organization's projects visible to the current user.
 */
export const localBillingList = async (
    organizationId: string,
    params?: LocalBillingListParams,
    options?: RequestInit
): Promise<PaginatedLocalBillingProjectListApi> => {
    return apiMutator<PaginatedLocalBillingProjectListApi>(getLocalBillingListUrl(organizationId, params), {
        ...options,
        method: 'GET',
    })
}

export const getLocalBillingStatementRetrieveUrl = (
    organizationId: string,
    params: LocalBillingStatementRetrieveParams
) => {
    const normalizedParams = new URLSearchParams()

    Object.entries(params || {}).forEach(([key, value]) => {
        if (value !== undefined) {
            normalizedParams.append(key, value === null ? 'null' : String(value))
        }
    })

    const stringifiedParams = normalizedParams.toString()

    return stringifiedParams.length > 0
        ? `/api/organizations/${organizationId}/billing/statement/?${stringifiedParams}`
        : `/api/organizations/${organizationId}/billing/statement/`
}

/**
 * Estimate monthly event costs for all projects in this organization. Requires an organization admin.
 */
export const localBillingStatementRetrieve = async (
    organizationId: string,
    params: LocalBillingStatementRetrieveParams,
    options?: RequestInit
): Promise<LocalStatementApi> => {
    return apiMutator<LocalStatementApi>(getLocalBillingStatementRetrieveUrl(organizationId, params), {
        ...options,
        method: 'GET',
    })
}
