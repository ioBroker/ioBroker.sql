/**
 * Repeat failed downloads of an axios instance: no answer, "too many requests" or an error of the server.
 * Any other answer, e.g. "404", is final.
 *
 * @param axios the axios instance
 * @param delays how long to wait before each further attempt, in ms; the schema tests time out after 10 s
 */
function retryServerErrors(axios, delays = [500, 1500, 4000]) {
    axios.interceptors.response.use(undefined, async error => {
        const { config, response } = error;
        const attempt = config?.retryAttempt || 0;
        const temporary = !response || response.status === 429 || response.status >= 500;
        if (!config || !temporary || attempt >= delays.length) {
            throw error;
        }
        console.warn(`${config.url}: ${error.message}, next attempt in ${delays[attempt]} ms`);
        await new Promise(resolve => setTimeout(resolve, delays[attempt]));
        return axios.request({ ...config, retryAttempt: attempt + 1 });
    });
}

module.exports = { retryServerErrors };
