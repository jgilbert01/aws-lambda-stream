import 'mocha';
import { expect } from 'chai';

import { defaultBackoffDelay } from '../../../src/utils';

describe('utils/retry.js', () => {
  it('should exponentially backoff by default', () => {
    const attempt0 = defaultBackoffDelay(0);
    const attempt1 = defaultBackoffDelay(1);
    const attempt2 = defaultBackoffDelay(2);
    const attempt3 = defaultBackoffDelay(3);
    const attempt4 = defaultBackoffDelay(4);

    const attempt10 = defaultBackoffDelay(10);

    expect(attempt0).to.equal(0);
    expect(attempt1).to.be.within(200, 200 + 200);
    expect(attempt2).to.be.within(200 * 2, 200 + 200 * 2);
    expect(attempt3).to.be.within(200 * 2 ** 2, 200 + 200 * 2 ** 2);
    expect(attempt4).to.be.within(200 * 2 ** 3, 200 + 200 * 2 ** 3);
    expect(attempt10).to.be.within(5000 - 200, 5000);
  });
});
