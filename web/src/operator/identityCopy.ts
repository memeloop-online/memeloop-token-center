export function identityCopy(locale: string) {
  return locale.startsWith('zh') ? {
    title: '身份管理', personal: '个人设置',
    sessionTitle: '当前会话', displayName: '显示名称', groups: '身份提供方的组', roles: '身份提供方的角色', scopes: '当前会话权限',
    groupsEmpty: '没有组', rolesEmpty: '没有角色', providerUnspecified: '身份提供方未提供',
    scopesEmpty: '没有权限', scopesUnavailable: '暂未提供权限详情', otherScopes: '其他权限',
    leaveDraft: '表单修改尚未保存。仍要离开当前页面吗？',
  } : {
    title: 'Identity management', personal: 'Personal settings',
    sessionTitle: 'Current session', displayName: 'Display name', groups: 'Identity provider groups', roles: 'Identity provider roles', scopes: 'Current session permissions',
    groupsEmpty: 'No groups', rolesEmpty: 'No roles', providerUnspecified: 'Not provided by the identity provider',
    scopesEmpty: 'No permissions', scopesUnavailable: 'Permission details are unavailable', otherScopes: 'Other permissions',
    leaveDraft: 'Your form changes are not saved. Leave the current page anyway?',
  };
}
