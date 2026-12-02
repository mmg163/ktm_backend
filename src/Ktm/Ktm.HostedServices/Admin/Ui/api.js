// Обёртка fetch для admin-API того же origin. Ничего не сохраняется в браузере (ни cookie, ни storage, ни кэш).

const jobsPath = '/admin/v1/reprocessing/jobs';
let accessToken = '';

export class ApiError extends Error {
    // problem - разобранный application/problem+json (или null), status - HTTP-статус (0 - сеть недоступна).
    constructor(status, problem, fallback) {
        super((problem && (problem.detail || problem.title)) || fallback || 'Ошибка запроса');
        this.status = status;
        this.problem = problem;
    }
}

async function request(method, path, body) {
    const init = { method, cache: 'no-store', credentials: 'same-origin', headers: { Accept: 'application/json, application/problem+json' } };
    const url = new URL(path, window.location.origin);
    if (url.origin !== window.location.origin) {
        throw new ApiError(0, null, 'Запрос к другому сервису запрещён');
    }

    const token = accessToken;
    const requiresToken = url.pathname === jobsPath || url.pathname.startsWith(jobsPath + '/');
    if (requiresToken) {
        if (!token) {
            throw new ApiError(401, null, 'Введите access-токен администратора');
        }
        init.headers.Authorization = `Bearer ${token}`;
        init.redirect = 'error';
    }
    if (body !== undefined) {
        init.headers['Content-Type'] = 'application/json';
        init.body = JSON.stringify(body);
    }

    let response;
    try {
        response = await fetch(url, init);
    } catch {
        throw new ApiError(0, null, 'Сервис недоступен');
    }

    let data = null;
    const type = response.headers.get('Content-Type') || '';
    if (type.includes('json')) {
        try {
            data = await response.json();
        } catch {
            data = null;
        }
    }

    if (!response.ok) {
        if (requiresToken && response.status === 401 && accessToken === token) {
            accessToken = '';
        }
        throw new ApiError(response.status, data, `HTTP ${response.status}`);
    }

    return data;
}

export const api = {
    get: path => request('GET', path),
    post: (path, body) => request('POST', path, body ?? {}),
    setAccessToken: token => { accessToken = token.trim(); },
};
