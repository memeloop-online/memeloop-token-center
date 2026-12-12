export function identityCopy(locale: string) {
  return locale.startsWith('zh') ? {
    title: '身份管理', description: '管理租户及访问管理接口的服务凭据。客户端凭据用于调用模型，在独立页面管理。',
    sessionTitle: '当前会话', displayName: '显示名称', groups: '身份提供方的组', roles: '身份提供方的角色', scopes: '当前会话权限',
    groupsEmpty: '没有组', rolesEmpty: '没有角色', providerUnspecified: '身份提供方未提供',
    scopesEmpty: '没有权限', scopesUnavailable: '暂未提供权限详情', otherScopes: '其他权限',
    tenants: '租户', services: '服务凭据', leaveDraft: '身份管理中的表单修改尚未保存。仍要离开当前页面吗？',
  } : {
    title: 'Identity management', description: 'Manage tenants and service credentials for management API access. Client credentials for model requests have their own page.',
    sessionTitle: 'Current session', displayName: 'Display name', groups: 'Identity provider groups', roles: 'Identity provider roles', scopes: 'Current session permissions',
    groupsEmpty: 'No groups', rolesEmpty: 'No roles', providerUnspecified: 'Not provided by the identity provider',
    scopesEmpty: 'No permissions', scopesUnavailable: 'Permission details are unavailable', otherScopes: 'Other permissions',
    tenants: 'Tenants', services: 'Service credentials', leaveDraft: 'Your identity management form changes are not saved. Leave the current page anyway?',
  };
}
