const express = require('express'), http = require('http'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const webpush = require('web-push');
const pg = require('pg');
pg.types.setTypeParser(20, Number);

const CODE = process.env.FAMILY_CODE;
const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, ssl: { rejectUnauthorized: false }, connectionTimeoutMillis: 20000, max: 8 });
pool.on('error', e => console.error('pool error:', e.message));
process.on('unhandledRejection', e => console.error('unhandled:', e && e.message ? e.message : e));
process.on('uncaughtException', e => console.error('uncaught:', e && e.message ? e.message : e));
const app = express();
app.use(express.json({ limit: '50kb' }));
const clients = new Map();
const ICON = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAgAAAAIACAIAAAB7GkOtAAAujklEQVR42u3dh1sV57728fxH55z33efss7P3TjHZSd7E5KSd9ESNGms0dqwxVkCkg4iCNAGliRQFpCNFiiBIKGIBLGBBsaOJ72OWUcRVZmbNzJryva/flcuLyOKZWev53LjqS/+29mt95t8VzDrZ8x+6zP/5+Rsd5v8qmPWy5y+6zH/+8q0O818KZoOS+asu898bv9Nh/qZgNsmel3WZv2+eosP8Q8FskT3/1GVeQn/0R3/0R38b6v/K1qkvoT/6oz/6o78N9dejANAf/dEf/dHfgPprXgDoj/7oj/7ob0z9tS0A9Ed/9Ed/9Des/hoWAPqjP/qjP/obWX+tCgD90R/90R/9Da6/JgWA/uiP/uiP/sbXX/0CQH/0R3/0R39T6K9yAaA/+qM/+qO/WfRXswDQH/3RH/3R30T6q1YA6I/+6I/+6G8u/dUpAPRHf/RHf/Q3nf4qFAD6oz/6oz/6m1F/bwsA/dEf/dEf/U2qv1cFgP7oj/7oj/7m1V95AaA/+qM/+qO/qfVXWADoj/7oj/7ob3b9lRQA+qM/+qM/+ltAf9kFgP7oj/7oj/7W0F9eAaA/+qM/+qO/ZfSXUQDoj/7oj/7obyX9pRYA+qM/+qM/+ltMf0kFgP7oj/7oj/7W099zAaA/+qM/+qO/JfX3UADoj/7oj/7ob1X93RUA+qM/+qM/+ltYf5cFgP7oj/7oj/7W1t95AaA/+qM/+qO/5fV3UgDoj/7oj/7obwf9JxYA+qM/+qM/+ttE/+cKAP3RH/3RH/3to/+zAkB/9Ed/9Ed/W+n/pADQH/3RH/3R3276Py4A9Ed/9Ed/9Leh/ooKAP3RH/3RH/3Nr/+rsgsA/dEf/dEf/S2hv8wCQH/0R3/0R3+r6C+nANAf/dEf/dHfQvpLLgD0R3/0R3/0t5b+0goA/dEf/dEf/S2nv4QCQH/0R3/0R38r6u+pANAf/dEf/dHfovq7LQD0R3/0R3/0t67+rgsA/dEf/dEf/S2tv4sCQH/0R3/0R3+r6++sANAf/dEf/dHfBvq/UADoj/7oj/7obw/9ny8A9Ed/9Ed/9LeN/uMKAP3RH/3RH/3tpP+fBYD+6I/+6I/+NtP/jwJAf/RHf/RHf/vpr6QA0B/90R/90d8C+r/qL7MA0B/90R/90d8a+ssrAPRHf/RHf/S3jP4yCgD90R/90R/9raS/1AJAf/RHf/RHf4vpL6kA0B/90R/90d96+nsuAPRHf/RHf/S3pP4eCgD90R/90R/9raq/uwJAf/RHf/RHfwvr77IA0B/90R/90d/a+jsvAPRHf/RHf/S3vP5OCgD90R/90R/97aD/xAJAf/RHf/RHf5vo/1wBoD/6oz/6o7999H9WAOiP/uiP/uhvK/2fFAD6oz/6oz/6203/xwWA/uiP/uiP/jbUX6cCQH/0R3/0R3+j6f+aDgWA/uiP/uiP/gbUX/MCQH/0R3/0R39j6q9tAaA/+qM/+qO/YfXXsADQH/3RH/3R38j6a1UA6I/+6I/+6G9w/TUpAPRHf/RHf/Q3vv7qFwD6oz/6oz/6m0J/lQsA/dEf/dEf/c2iv5oFgP7oj/7oj/4m0l+1AkB/9Ed/9Ed/c+mvTgGgP/qjP/qjv+n0V6EA0B/90R/90d+M+ntbAOiP/uiP/uhvUv29KgD0R3/0R3/0N6/+ygsA/dEf/dEf/U2tv8ICQH/0R3/0R3+z66+kANAf/dEf/dHfAvrLLgD0R3/0R3/0t4b+8goA/dEf/dEf/S2jv4wCQH/0R3/0R38r6S+1ANAf/dEf/dHfYvpLKgD0R3/0R3/0t57+ngsA/dEf/dEf/S2pv4cCQH/0R3/0R3+r6u+uANAf/dEf/dHfwvq7LAD0R3/0R3/0t7b+zgsA/dEf/dEf/S2vv5MCQH/0R3/0R3876D+xANAf/dEf/dHfJvo/VwDoj/7oj/7obx/9nxUA+qM/+qM/+ttK/ycFgP7oj/7oj/520/9xAaA/+qM/+qO/DfXXqQDQH/3RH/3R32j6vx4w7SX0R3/0R3/0t6H+mhcA+qM/+qM/+htTf20LAP3RH/3RH/0Nq7+GBYD+6I/+6I/+RtZfqwJAf/RHf/RHf4Prr0kBoD/6oz/6o7/x9Ve/ANAf/dEf/dHfFPqrXADoj/7oj/7obxb91SwA9Ed/9Ed/9DeR/qoVAPqjP/qjP/qbS391CgD90R/90R/9Tae/CgWA/uiP/uiP/mbU39sCQH/0R3/0R3+T6u9VAaA/+htN/39snjo5ZME3O1fNTdqyIiNs08FdIUUpsRWZybX5GY0leccri9pry39trO5pqTvV1tDXfux0R+Ppk+K/4s/iK+Lr4v8Wt9eKv5nZWCK+S3xvaFGKuBy/jLB5SVu+3bnq/dAF/9wyFf3R3wL6Ky8A9Ed/X+k/yX/m1zErl6RtDyxMSKw5WNhWLQTvGx68fnv0kV4RP+v08KD4ueKnizVsK0xYmr79m50r3wiYif7obxb9FRYA+qO/bvp/ucPPb39YdOl+8Vv58XNdl0evPTJ2xApbz3Xlt1buKNu/MiPsqxg/9Ed/Y+qvpADQH/21m3eD5y/cGxhxJP3QiZrui2fHHj54ZP6IoxDHcvjE0ajS9EVp2yaH/oj+6G8E/WUXAPqjv7rzesDM+cn+UaX7SjsbBq8NPbJHzl8bKus8Fl22b0GK/5vbfkB/9PeJ/vIKAP3RX5V5P3ThmqyofQ1FJ8/3PSKPHnWe79t/rHhddtSH4T+hP/rrpr+MAkB/9Pdm3tk+b1VmZEZjyamhfsR3E3F+spqOrMmKfC9kPvqjv6b6Sy0A9Ed/ZTMrYdPuypy2/m5kV5C2/p74qgNzkzajP/prob+kAkB/9Jc1bwTMWpMVld9adXl0BMTVeWbRzZGCtup12VFvbZuN/uivlv6eCwD90V/6E3i25MVVdjU/ePgQsjWKOLdV3c3++XHvh/6I/uivbQGgP/p7nLe2zdmct7u6uwWddU5Nz/Gt+XHvbp+L/uivfgGgP/q7n1WZESUd9Q8s8VR9U/+b4MjJ+jVZkeiP/qoVAPqjv6uZEf9Lev1h7t833iuQR/Y1FM1K2ID+6O9VAaA/+jt5aDdwVmBhQivP5zHBc4e6gw4lvh00G/3RX3YBoD/6T5jv49ZnHCu5efc2tpoo4vrKaiqZuecX9Ed/qQWA/ug/flZnRdb2toGpqVN3qm1dThT6o7+HAkB/9HfMa/4zg4tSennJrrVeYBxWnPLmth/QH/2dFAD6o7+YySELdlfm8ACvVXPl5kh8dc6H4QvRH/2fFQD6o//HEUtSagtu37+LkpaPuJZT6ws/i16K/jbX/3EBoL/N9f8kcmla/aGxBzyd314Ze/ggveHw59FL0d+2+isqAPS3iv7vhywQv/XfezCGhrbN/QdjqXUFH0f8hP421H+S7AJAf0voPyngh9iKrNE7txCQiIzevRVXlf120Gz0t5X+MgsA/S2hf9ChxPPXhlGPTMiFkeGQomT0t4/+cgoA/c2v/4r9Ye0DvUhH3KRjsHd1Vjj620F/yQWA/ibX/9vYNSUddehGJKb0ZP33cWvR39r6SysA9Dez/q9s+T6uMof36CdyI24zCdUH3gicgf5W1V9CAaC/mfVfmRHRc+kclhHF6b10bm12JPpbUn9PBYD+ptX/w/BFeccr8YuokoK2qs+ilqC/xfR3WwDob1r9t+TFDd24CltExQyPXgssjEd/K+nvugDQ35z6fxK5tKi9Fq2IRinpqPtyx3L0t4b+LgoA/c2p/8bcWH7xJ5r/U+DG1S35u9DfAvo7KwD0N6H+bwfNzWkuwyaiWw62lE8OmY/+ptb/hQJAfxPq/9Pebd0Xz0IS0Tk9l84u27cd/c2r//MFgP4m1D+6dD8SER9mZ0UG+ptU/3EFgP5m0//9kIU83ksM8cjwybpPIhehv+n0/7MA0N9s+s9P9ucVXsQ46b10bnFaIPqbS/8/CgD9zaZ/QEHCvbH7oEMMFXGbDD6ciP4m0l9JAaC/b/VPqS3AGmLYpNUXor9Z9J8UKLMA0N+H+r8bPL/kZD3EEIOnrLPhw/CF6G98/eUVAPr7UP/vYte09neDCzFFTgz0zIj/Gf0Nrr+MAkB/H+q/cG9g/9VLsEJMlIFrl5amb0d/I+svtQDQ34f6r8uOHr3Lh/cS82X07u0NuTHob1j9JRUA+vtQ/4CCBBwhpo7Epwahv/76ey4A9Peh/hElafBBLJDosn3ob0D9PRQA+vtQ/53lmcBBLJO4qmz0N5r+7goA/X2of1xlDmQQiyWhJhf9DaW/ywJAfx/qH191ACyIJZNYcxD9jaO/8wJAfx/qv5vf/Ym1/x1QfQD9DaK/kwJAfx/qH1OWARDE8tlVmYX+RtB/YgGgvw/1DytOhQZik0SVpqG/z/V/rgDQ34f6b82PBwViqwQd2oP+vtX/WQGgvw/1X5UZef/BGCIQW0Xc5tfnRKO/D/V/UgDo70P95yVtvTx6DQ6IDXP55sii1AD095X+jwsA/X2o/5c7VvLBXsTO6b10buqu1ejvE/11KgD0dzr/Cpxd29sGAcTmqe87MTlkHvrrr/8bOhQA+ruaA83lbH5CRPKOV6C//vprXgDo72p28JR/QsZlV0Um+uusv7YFgP6uZnVWJBuekAn55UA0+uupv4YFgP6u5tvYNeeuXGS3EzIh/VcvTo9fh/666a9VAaC/q/nH5mmVXc1sdUKcpqan5c1tM9BfH/01KQD0dzN7qnPZ5IS4SdLRg+ivj/7qFwD6u5mVGeFsb0I8Zl1OJPrroL/KBYD+buaj8MVdF8+ytwnxmJ5LZ7/YsQz9tdZfzQJAf/eT3VTGxiZEYg4eL0d/rfVXrQDQ3/1syI1lSxMiK1vzd6G/pvqrUwDo734+iVhyamiA/UyIrPQND3wVsxz9tdNfhQJAf4+TcayEzUyIgmQ3H0F/7fT3tgDQ3+Os2B/GNiZEcdZmR6C/Rvp7VQDo73Fe95/ZdKaTPUyI4hw/9+u7wbPRXwv9lRcA+kuZyCP72MCEeJmd5fvRXwv9FRYA+kuZr3asvDBymd1LiJe5eP3ytN2r0V91/ZUUAPpLnP0NxWxdQlRJVlMJ+quuv+wCQH+JMzdp672x++xbQlSJ2E2LUgPQX1395RUA+kufQydq2LSEqJjijlr0V1d/GQWA/tJnSXow25UQ1bMqMxT9VdRfagGgv6w5crKBvUqI6in/9Rj6q6i/pAJAf1mzLD2EjUqIRlmdGYb+aunvuQDQX+4Ud9SxSwnRKKWd9eivlv4eCgD95c6ClIDff/+dXUqIRhH7a+m+IPTXvADQX8HktpSzRQnRNPmtFeivbQGgv4KZuvvnG3dusj8J0TQ37tyalbAe/bUqAPRXMP+98Ts+8J0QfZJ89CD6a1IA6K9M/3eDfzw11M/OJESH9A0PfByxAP1VLgD0V6a/mM15cWxLQnRLYGE8+qtZAOivWH8x5b82sicJ0S2VXU3or1oBoL83+s+I33B37B57khDdInbc3KSN6K9CAaC/N/qLia3IYkMSonPiq7PR39sCQH8v9f/75mnHz3WxGwnROW39XW8ETkd/oxeAhfUXsyAlkK1IiE+yNH0b+iueN7d9/xL6e6M/T/8nxId5+oIA9Fegv+YFYHn9X940pYX7fwjxUVr7uybpQr8l9de2ACyvv5jZCZse/vYb+5AQn0TsvgV7t6K/Mv01LAA76C8m8kg6m5AQHyamfD/6K9NfqwKwif5iyjqPsQMJ8WEquxrRX5n+mhSAffT/KHzxhZHL7EBCfJiL1y9/GbMM/RXor34B2Ed/MX4Z4Ww/QnyedTmR6K9Af5ULwFb6i4mrOsDeI8TnSTyai/4K9FezAOymv5jKrib2HiE+T3VPM/or0F+1ArCh/pNDFvRfvcTeI8TnGbx26dOoRegvV391CsCG+ouZn+zPxiPEIFmSHoj+cvVXoQDsqb+YwMJEdp3H9A0NVna1HGypym4qL2yrbTzdeXl0xBi/Mw7V9p7Ib60RCxP/FX8WXzHCwsT5EWdJnCuxMHHexNkT55AbkseEFiehv1z9vS0A2+ovJq3+MLvOae6O3ctoLJ2fvO1vG6f/29qvX5zJIYs3HYyv7+vQf23F7fV++yMnBcx1ujDxdfF/xd/Rf2HibIhzIs6M04WJMynOpzirfOyEq2Q0FqG/XP29KgA76y+mqruFXTcho3dvhRSl/nXDNKeKvThf7lhT0Fqjz9oSawreCVogcWHib4q/r8/CxBkQ50HiwsS5FWdYnGdubBNytPc4+svVX3kB2Fz/NwNn8xHwE5LVVP7KllkSIRs/cxID+oYHtaSh7dNIPwULE98lvlfD+8eGB8WxK1iYOM/ibHOTe/5kDrwfOg/9ZemvsABsrr+Yb3auvnnvDrvuaX45sFsBZE/nv36ZWth2VIuF7ao44M3CxIhL0GJh4njFUXuzMHHOueE9za17d6bHr0V/zQsA/cUsTtvOlnua+cnbvETWMal1ReouLKAgSZWFictRd2HiSFVZmDjz3Pyexi8jBP21LQD0d8yW/Dj2myM/7Q1WxTLHZKt3z0ZIUaqKCxOXptbCxDGquDBx/rkROhJ0aA/6a1gA6P90dpZnst9EthUmq2iZY1rOqvABO5mNZaovTFym9wsTR6f6wsS1wE1RJK4qG/21KgD0Hz/7jxWz38o6m1S3TMxnUau8XFj/1Ut/WT9F9YWJy/T+td/i6LQ4aeK64AaZ3VSC/poUAPpPmKL2WvbbxxErtLBMTGxFjjcLW74vQqOFiUv2ZmHiuDRamLguuEEeOVmH/uoXAPq/OHWn2my+2fY1lGhkmZiXN824c1/hK56On+vWbmFixOUrW5g4InFc2i1MXCM2v0029J1Af5ULAP2dfRD81BMDvTbfbP8btVJTZ5OOFipb2OqsHZouTFy+soWJI9J0YeIasfltsmPw1BuB36O/agWA/q5eBdY3NGDnndba36OpZWK+ilmrYGH3H4z9Zf13mi5MXL74KQrWJo5I65Mmrhc73yxPDw+6eS0Y+ssrAPR3Ne+HLjw/MmznnRZ5JENry8Qo+LjN0pONOixM/BS5CxPHosPCxPVi55vlhZHh/3XxptDoL68A0N/NfBK59MrNETvvtBnxm3XgTMFrg7cf2qvDwsRPkbswcSw6LExcL3a+WV69ef3rnSvQ39sCQH/38+UOvxt3bP1uXK/5z9aBs7DifXIXNifRX4eFiZ8id2HiWHRYmLhe7HyzHL1za+ru1ejvVQGgv5Q3Arpl4zcCujt2TwfLxKzMiJK7tg/Dl+mwMPFT5C5MHIs+J83O7xd9+/7EtwNCf3kFgP5S5rvYNYqfpGiBXB4d0ceyH1OC5K7tzcD5OixM/BS5CxPHos9JM8jn7fjqV5OZe35Gf4UFgP4UgJQM61YAyQoKYJ4uBTBPdgEk61QAwxQA+isoAPSXdRfQbRvfBSTKz7h3AYXpchdQmHHvArLzrya379+dHr8O/WUXAPrzILCsvLpVjweBQ4vT5S5sVsJWHRYmforchYlj0WFh4nqx9YPAdx8/CIz+8goA/eXOp4+fBnrdzjttetwmHTjLl/9pkVq8O6kq774pjkWHhYnrxc43y6u3rn+zcwX6a1wA9tZfzAehCy/Y+4Vg4SV6PKlx4NqQ3IWVdDTosDDxU+QuTByLDgsT14udb5YXr1/+LGox+kuff8kuANvr/7eN3/1r2+y+YVu/FYQWb2o/YT6PXq3s8Yn/WPeNpgsTl6/sfnZxRFqfNFU+SsG8OXN58IPQeegvXX+ZBYD+f8zfN01tt/2bwWn3XtCO2VOdp2xhfho/3Oon/6FpR8QRabow3hH65PlTbwZOR3/p+sspAPQfN3WnTth8s6n1qbZO568bpo3eva1sYU1nOjV1Vly+0ocob4vj0m5hqn+isuly7HQ7+svSX3IBoP/zU9xR98j2+SB0qUaWRZd69Ymbi9NCNVqYuGRvFiaOS6OFieuCG2RpZz36y9JfWgGg/wuTwUdCPnpU3F6vyV0Z4cu9XFjf8OC/r1X/kQBxmeKSvb3rLHy5FidNXBfcIHOaj6C/LP0lFAD6O5vYiiz2m8iWvD2qW9bQ1+H9wtLqi1VfmLhM7xcmjk71hYlrgZviH4+yZKO/LP09FQD6uxj//Hj2myNzkwJVtCxdvc81DChIUnFh4tLUWli6qp+mKc4/N0JHth9OQH9Z+rstAPR3PUvStrPfHLn/YOyHPeq8/jahOl/dtW3MjVNlYeJy1F2YOFJVFibOvLKPJ7NkVmWGor8s/V0XAPq7ne9i19j5HaGd7b1oLy3Laa7QYmFRXn94WZQ2H7MljtfLhYlzzg3vaW7fuzNzzzr0l6W/iwJAf0/z1rY5Nv9Y4BeTWlek7GmO38dt7Dx/RruFlXU2vR+yWMHCxHeJ79VuYeKoxbEre5osT/qckNPDg/8TNg/9ZenvrADQX9rU9Bxn103I8OjI1vwE6c/A+Sh8eVZTuT5ri63Iec1/juSP1poj/r4+CxNn4CPJTw0S51acYTu/57Or1Pa2or9c/V8oAPSXPPsa+BXMeUZuj6bUHpoRv9nVuzK8GThvTVZMRVez/ms72FL1097glzfNcLow8XXxf8Xf0X9h4myIc+Lq8wzEmRTnU5xVcW65gTnv0cZi9Jer//MFgP5yJuhQErvOfR7+9rBjsK+ovX5fQ0lqXVF2U3lV9/GBq0NGWFvvpYHSzsaMxtLUusPiv+LP4itGWJg4P+IsiXMlzpg4b+LsiXMoziQ3J/cJK05Gf7n6jysA9Jc5C1IC2HWEGCTL0rehv1z9/ywA9Jc/H4QtHLw2xMYjxOc5PzL07I2g0V9eAaC/gtn0eKq6m9l7hPg8R3tb0F+B/goLAP0ds6c6l71HiM+TXHsQ/RXo/68g+QWA/k9nVWYEe48Qn2f9gSj0V6C/7AJA//HzSeSSSzeusP0I8WGGblz9eudy9Fegv7wCQP8Xp6KrkR1IiA9T3d2E/sr0l1EA6O90okv3sQMJ8WF2VWagvzL9pRYA+ruauUlbfv/9dzYhIT6J2H2L0vzRX5n+kgoA/d3MP7dMa+3vZh8S4pO0D/S8FTQD/ZXp77kA0N/jJB7NYx8S4pOk1uejv2L9PRQA+kuZRanb2IeE+CQrMrajv2L93RUA+kucV7Z+39bfw1YkRO/7fwZ73t4+E/0V6++yANBf1sRV5bAbCdE5iUdz0d8b/Z0XAPrLndmJG/loVkL0jNhxC/ZuQX9v9HdSAOgvd17+Y3hjOEL0TE1PC/p7qf/EAkB/ZfqLCSiIZ08SoluCixLQ30v9nysA9Fesv5gPwhaeuTzItiREh5y9cv6z6EXo76X+zwoA/b3R3zFJvCCAEF2SWl+A/t7r/6QA0N97/cXMiP/l1r07bE5CNI3YZfOSN6K/9/o/LgD0V0V/x+S3VrE/CdE0h05Uo78q+utUADbRX8yStCD2JyGaxi8zGP1V0f8tHQrAPvo7pqzzGFuUEI1S2dWI/mrpr3kB2E1/MSszwtmlhGiUn3Mi0V8t/bUtABvq75iKriY2KiGqp7qnGf1V1F/DArCt/mL8MsLYq4SonnU5Eeivov5aFYCd9XdMSUcd25UQFVPWWY/+6uqvSQGgv5if9gY+ePiQTUuIKhG7adn+IPRXV3/1CwD9n052Uyn7lhBVknu8DP1V11/lAkD/8TNl15qhG1fZuoR4meHRaz8k/Iz+quuvZgGg/4uzszyT3UuIl4mrykJ/LfRXrQDQ3+m8HTSntb+bDUyI4pwY6Pmf8Pnor4X+6hQA+ruZtdlR7GFCFGdDbjT6a6S/CgWA/h7nQHMZ25gQBclrLUd/7fT3tgDQX8p8uWPF2csX2MyEyMq5Kxem7l6F/trp71UBoL/02Zofx34mRFaCDu9Bf031V14A6C938lsr2dKESEzhiSr011p/hQWA/nLn75unfLFjRd/QABubEI85PTwwZZcf+mutv5ICQH8F+jtmfc4O9jYhHrM5Lwb9ddBfdgGgv2L9HZNSW8D2JsRN0hsK0V8f/eUVAPp7qb+YNwN/qD3VxiYnxGka+treC5mN/vroL6MA0N97/R0zI/6XCyPDbHVCJuTi9ctzkzagv276Sy0A9FdLf8dsyN3JbidkQrbmx6K/nvpLKgD0V1d/x8RV5bDhCXmaxJoD6K+z/p4LAP210N8xhW3VbHtCRIraa9Bff/09FAD6a6e/mPdDf2w6c5LNT2yelrMnP41ciP766++uANBfU/0dM233ujOXz0MAsW3OXjk/K2E9+vtEf5cFgP466O+YJWlBI7dHgYDYMNdvj/plBKO/r/R3XgDor5v+fz4pKOa333+DA2KriNu81k/7QX/ZBYD+OuvvmODDSYhAbJXwkhT0963+EwsA/X2iv2N2lO0HBWKT7K7MQH+f6/9cAaC/D/V3THz1AWgglk/S0Vz0N4L+zwoA/X2uv2OSj+YDBLFwUusL0N8g+j8pAPQ3iP68YyixdrR+p0/0l10A6G8o/f/sAP4dQKyWNH73N5j+OhUA+sudf2yeklCTCxnEMkmpPYj+RtP/7e3TX0J/A+rvmNiKTOAgFkh8VRb6G1B/zQsA/RXr75iw4r3wQUydqNJU9Dem/toWAPp7qb9jtuTtvjt2H0eI6XJv7H5gYRz6G1Z/DQsA/VXR3zF++0Mv3bgCKMREGbpxZW12GPobWX+tCgD9VdTfMbMSNvx64TSsEFOk6+LpH1M2ob/B9dekANBfdf0d82nk4qruZnAhBk9NT8tXMUvR3/j6q18A6K+R/o55ZcvUjGPFEEMMm+zmEuEg+ptCf5ULAP011f/JbJkSXrL3t99/xxpiqIjbZLTGT/hBf3X1V7MA0F8f/R2zfH/w2SsXQIcYJOeuXFiVGYr+5tJftQJAfz31d8zn0csquhqhh/g81d1N38auQH/T6a9OAaC//vo/nfjqHAAiPkzi0QNa04/+GumvQgGgvw/1d8zKzLCzfLI80T1nr5xflx2O/ubV39sCQH+f6++YjyJ+OnSiBpKIbinqqPk8ejH6m1p/rwoA/Q2i/9MJOpQwcnsUm4imuX57NKQ4UQf60V9r/ZUXAPobTX/HfLdrdWVXE0gRjVLV3TQ9fg36W0N/hQWA/sbU/59/TkhR8nX+KUDU/cX/zs3wIymTdKEf/fXRX0kBoL/B9XfMNzv9SjrqYIuoktLOuqm7V6G/xfSXXQDobwr9HfPKlikdg73gRbxJ/9ULW/NjBf3obz395RUA+ptIfzGFbdX4RbxJekPhB2Hz0N+q+ssoAPQ3l/5BhxLwiyhOTU/L/JRNDvrR36r6Sy0A9DeX/p9HL73/YAzFiIL0Dp3bnLfzKf3ob2H9JRUA+ptLfzFlnQ1ARuTmys2RmPJ9b4yjH/2trb/nAkB/0+m/Yn8IlhFZuffgfmp9/seRCyehv53091AA6G86/cWcGOhBNCI92c0l38aumEA/+ttBf3cFgP5m1H9VZhiiEYnJPV72fdzqF+lHf5vo77IA0N+M+otp6GvHNeI+D397mNN8ZJoL+tHfPvo7LwD0N6n+U3etRjfiJjfv3k5vKPwmdrkr+tHfVvo7KQD0N6n+YlJq8zCOOM3gtUu7KjM+jPjRDf3obzf9JxYA+ptXfzH9Vy8iHZmQ4+d+9S/Y7d599Len/s8VAPqbWv+pu9eAHXmasYcPCtuqfkrzl0I/+ttT/2cFgP6m1l9MREkq6hGR7otndpSlf/LCk/rRH/2dFwD6m11/MRW/NmKfvR/gvZV3vHxxeoB099Hf5vo/LgD0t4D+Yi5cvwyC9szR3pat+bve2f6DXPrR3+b6KyoA9Dee/u9sn42Ddkvz2ZPhJSmfRS2eFDDt8aA/+sucd2QXAPobT38x0+PXAaJN0ni6PaIk5auYZU/cR3/0V6q/zAJAf0PqL2ZlRigyWvr+/dvlvzYEFMQ9fmh3vPvoj/5e6C+nANDfqPqL8S+IQ0nrpefS2fSGQ8v3Bb3xIvroj/5e6y+5ANDfwPqLCS/ZC5fWyPlrQ4dOVPsX7Ppix9JJbtxHf/T3Wn9pBYD+xtZfTHRpOnSaN6eHB/NbKwMK4r6L9fOMPvqjv0r6SygA9De8/mIij/AqMDPl6s3rdafaEmtyV2aGfhSxQAb66I/+6unvqQDQ3wz6W+kj4L/YsXRNVnh8dU5lV6OV3tpIHIs4oj3VOWuzI76MWfZ6wLSng/7o7yv93RYA+ptEfzHrsqMsoOT9B2Ov+k8dP28F/TAzYf2mgzvFL8ulnfVdF8/cvHvb+M/Y6b54pqyzIelo7ua8nbMS1r+zfdZ48dEf/Q2iv+sCQH/z6C9mXtJmCxTAhZHhCQXw4rzmP/XD8B9nJ/6yPicqujQ9o7GooutY+2Cv+N57Y/d1W6r4WeIndgz2VnQ1ZjYW7yhLX38gek7Sho8iFriyHv3R32j6uygA9DeV/mI+ivjJEi9t7fSov/t5L3jOVzHL5yRuWLE/eNPBmNDipF0VGXvr8rObSgrbqsS/Iap7muv7TjSfPdna39U+0CMEd4z4s/iK+Lr4vzU9zeJvFp6oym4+Ir53V2VmaHGy+F3eLyN4btLGr3eumBwyV7ry6I/+htXfWQGgv9n0d8zonVtmLwABrjf6qzLey47+6G8W/V8oAPQ3p/5ims+cNHsBBBbGoz/6o79u+j9fAOhvWv3FJB09aPYCmLJ7NfqjP/rrpv+4AkB/M+svZlFqoKn1H7pxFf3RH/311P/PAkB/k+vvmFv37pi3APJaK9Af/dFfT/3/KAD0t4T+Yg63HzVvAazICEF/9Ed/PfVXUgDob0z9X9k6dcX+EJPqPzx6Ff3RH/111v+dYJkFgP6G1d8xJn37hOTag+iP/uivs/7yCgD9Da6/mMjSNDMWwGfRS9Af/dFfZ/1lFAD6G19/Ma8HTL9264a59M9tKUN/9Ed//fWXWgDobwr9HRNlts8G+DJmGfqjP/rrr7+kAkB/E+nvmNPDA6a79x/90R/9ddbfcwGgv+n0F7MyM8wU+p+7cgH90R/9faW/hwJAfzPq75gDLWVmee4/+qM/+vtEf3cFgP7m1V/Ma/7Teof6jaz/3rp89Ed/9Peh/i4LAP1Nrb9jZu5Z/+DhQ2PqX3uqFf3RH/19q7/zAkB/C+jvmJ8PRBtQ/1ND/e+FzEV/9Ed/3+rvpADQ3zL6Oyb4cJKh9L94/fI3sX7oj/7o73P9JxYA+ltMf8eEFacY51N/p8atQX/0R38j6P9cAaC/JfV3jH9BnM/177l09quY5eiP/uhvEP2fFQD6W1h/xyxJD7pyc8RX+ld1N729fRb6oz/6G0f/JwWA/pbX3zGfRC6uPdWqv/7x1Tk85wf90d9o+j8uAPS3if7j3yzo4W+/6UN/18UzC1P90R/90d+A+utUAOhvHP0d88WOZUUdtZrSf/v+3ZjyfbzTA/qjv2H1/386FAD6G03/pzM/eXNlV5MW9CfX5k0OnYv+6I/+RtZf8wJAf8Pq/+qf833c2szG4ut3bqpyh094yd63gn7g/f3RH/2Nr7+2BYD+xtd//KzKDDt4vOL8yLBc9zsGe/dU58zY8zOf64v+6G8i/TUsAPQ3l/7j54vopT/nRCXW5JaerG8f6Bm4eunqreujd2/duHNzePTa6eGBxjMdea0VUaVpi9MC3wmePcF99Ed/9DeF/loVAPqbV38n4y970B/90d/4+mtSAOiP/uiP/uhvfP3VLwD0R3/0R3/0N4X+KhcA+qM/+qM/+ptFfzULAP3RH/3RH/1NpL9qBYD+6I/+6I/+5tJfnQJAf/RHf/RHf9Ppr0IBoD/6oz/6o78Z9fe2ANAf/dEf/dHfpPp7VQDoj/7oj/7ob179lRcA+qM/+qM/+ptaf4UFgP7oj/7oj/5m119JAaA/+qM/+qO/BfSXXQDoj/7oj/7obw395RUA+qM/+qM/+ltGfxkFgP7oj/7oj/5W0l9qAaA/+qM/+qO/xfSXVADoj/7oj/7obz39PRcA+qM/+qM/+ltSfw8FgP7oj/7oj/5W1d9dAaA/+qM/+qO/hfV3WQDoj/7oj/7ob239nRcA+qM/+qM/+ltefycFgP7oj/7oj/520H9iAaA/+qM/+qO/TfR/rgDQH/3RH/3R3z76PysA9Ed/9Ed/9LeV/k8KAP3RH/3RH/3tpv/jAkB/9Ed/9Ed/G+qvUwGgP/qjP/qjv9H0fzdkxkvoj/7oj/7ob0P9NS8A9Ed/9Ed/9Dem/toWAPqjP/qjP/obVn8NCwD90R/90R/9jay/VgWA/uiP/uiP/gbXX5MCQH/0R3/0R3/j669+AaA/+qM/+qO/KfRXuQDQH/3RH/3R3yz6q1kA6I/+6I/+6G8i/VUrAPRHf/RHf/Q3l/7qFAD6oz/6oz/6m05/FQoA/dEf/dEf/c2ov7cFgP7oj/7oj/4m1d+rAkB/9Ed/9Ed/8+qvvADQH/3RH/3R39T6KywA9Ed/9Ed/9De7/koKAP3RH/3RH/0toL/sAkB/9Ed/9Ed/a+gvrwDQH/3RH/3R3zL6yygA9Ed/9Ed/9LeS/lILAP3RH/3RH/0tpr+kAkB/9Ed/9Ed/6+nvuQDQH/3RH/3R35L6eygA9Ed/9Ed/9Leq/u4KAP3RH/3RH/0trL/LAkB/9Ed/9Ed/a+vvvADQH/3RH/3R3/L6OykA9Ed/9Ed/9LeD/hMLAP3RH/3RH/1tov9zBYD+6I/+6I/+9tH/WQGgP/qjP/qjv630f1IA6I/+6I/+6G83/R8XAPqjP/qjP/rbUH9FBYD+6I/+6I/+5tf/PdkFgP7oj/7oj/6W0F9mAaA/+qM/+qO/VfSXUwDoj/7oj/7obyH9JRcA+qM/+qM/+ltLf2kFgP7oj/7oj/6W019CAaA/+qM/+qO/FfX3VADoj/7oj/7ob1H93RYA+qM/+qM/+ltXf9cFgP7oj/7oj/6W1t9FAaA/+qM/+qO/1fV3VgDoj/7oj/7obwP9XygA9Ed/9Ed/9LeH/s8XAPqjP/qjP/rbRv9xBYD+6I/+6I/+dtL/zwJAf/RHf/RHf5vp/0cBoD/6oz/6o7/99FdSAOiP/uiP/uhvAf3fC5VZAOiP/uiP/uhvDf3lFQD6oz/6oz/6W0Z/GQWA/uiP/uiP/lbSX2oBoD/6oz/6o7/F9JdUAOiP/uiP/uhvPf09FwD6oz/6oz/6W1J/DwWA/uiP/uiP/lbV310BoD/6oz/6o7+F9XdZAOiP/uiP/uhvbf2dFwD6oz/6oz/6W15/JwWA/uiP/uiP/nbQf2IBoD/6oz/6o79N9H+uANAf/dEf/dHfPvo/KwD0R3/0R3/0t5X+TwoA/dEf/dEf/e2m/+MCQH/0R3/0R38b6q9TAaA/+qM/+qO/0fSfrEMBoD/6oz/6o78B9de8ANAf/dEf/dHfmPprWwDoj/7oj/7ob1j9NSwA9Ed/9Ed/9Dey/loVAPqjP/qjP/obXH9NCgD90R/90R/9ja+/+gWA/uiP/uiP/qbQX+UCQH/0R3/0R3+z6K9mAaA/+qM/+qO/ifRXrQDQH/3RH/3R31z6q1MA6I/+6I/+6G86/VUoAPRHf/RHf/Q3o/7eFgD6oz/6oz/6m1R/rwoA/dEf/dEf/c2rv/ICQH/0R3/0R39T66+wANAf/dEf/dHf7PorKQD0R3/0R3/0t4D+sgsA/dEf/dEf/a2hv7wCQH/0R3/0R3/L6C+jANAf/dEf/dHfSvpLLQD0R3/0R3/0t5j+kgoA/dEf/dEf/a2nv+cCQH/0R3/0R39L6u+hANAf/dEf/dHfqvq7KwD0R3/0R3/0t7D+LgsA/dEf/dEf/a2tv/MCQH/0R3/0R3/L6++kANAf/dEf/dHfDvpPLAD0R3/0R3/0t4n+zxUA+qM/+qM/+ttH/2cFgP7oj/7oj/620v9JAaA/+qM/+qO/3fQX8/8BqCGOoWQDOwAAAAAASUVORK5CYII=', 'base64');
const EMO = ['👍', '❤️', '🤣', '👎', '🔥', '🥰', '👏', '😮', '😢', '🙏', '😡', '🎉', '🤔', '👀', '💯', '😎', '😂', '🤯', '😍', '🥳'];
let VAPID_PUBLIC = '';

app.get('/', (q, r) => r.set('Cache-Control', 'no-cache').sendFile(path.join(__dirname, 'index.html')));
app.get('/sw.js', (q, r) => r.set('Cache-Control', 'no-cache').type('application/javascript').sendFile(path.join(__dirname, 'sw.js')));
app.get('/health', (q, r) => r.send('ok'));
app.get('/icon.png', (q, r) => r.type('png').set('Cache-Control', 'public,max-age=86400').send(ICON));
app.get('/api/vapid', (q, r) => r.json({ key: VAPID_PUBLIC }));
app.get('/manifest.json', (q, r) => r.type('application/manifest+json').send(JSON.stringify({
  name: 'Фамиграм', short_name: 'Фамиграм', start_url: '/', display: 'standalone',
  background_color: '#101214', theme_color: '#2f7d5b',
  icons: [{ src: '/icon.png', sizes: '192x192', type: 'image/png' }, { src: '/icon.png', sizes: '512x512', type: 'image/png', purpose: 'any' }]
})));

function broadcast(obj, allow) {
  const s = JSON.stringify(obj);
  for (const [ws, id] of clients) if (ws.readyState === 1 && (!allow || allow(id))) ws.send(s);
}

const hidden = new Set();
async function pubUser(id) { return (await pool.query('select id, name, avatar, bio from users where id=$1', [id])).rows[0]; }
async function getCode() { const r = await pool.query("select v from kv where k='code'"); return r.rows.length ? r.rows[0].v : CODE; }
async function pushAdmin() {
  const rows = (await pool.query('select id, banned, muted, admin from users')).rows, flags = {};
  rows.forEach(x => { flags[x.id] = { ban: x.banned, mu: x.muted, adm: x.admin }; });
  const s = JSON.stringify({ type: 'adm', flags });
  for (const [ws] of clients) if (ws.isAdmin && ws.readyState === 1) ws.send(s);
}

app.post('/api/login', async (req, res) => {
  try {
    const name = String(req.body.name || '').trim().slice(0, 30), code = String(req.body.code || '');
    const cur = await getCode();
    if (!name || !cur || code !== cur) return res.status(401).json({ error: 'Неверное имя или код' });
    let r = await pool.query('select id, token, banned from users where lower(name)=lower($1)', [name]);
    if (r.rows.length && r.rows[0].banned) return res.status(403).json({ error: 'Вы заблокированы администратором' });
    if (!r.rows.length) {
      const first = !(await pool.query('select 1 from users where admin')).rows.length;
      r = await pool.query('insert into users(name, token, admin) values($1,$2,$3) returning id, token', [name, crypto.randomBytes(24).toString('hex'), first]);
      broadcast({ type: 'user', u: { id: r.rows[0].id, name, avatar: null, bio: '' } });
      pushAdmin();
    }
    res.json({ token: r.rows[0].token });
  } catch (e) { console.error(e); res.status(500).json({ error: 'Ошибка сервера' }); }
});

app.get('/api/story/:id', async (req, res) => {
  try {
    const u = (await pool.query('select id from users where token=$1 and not banned', [String(req.query.t || '')])).rows[0];
    if (!u) return res.status(401).end();
    const s = (await pool.query('select img from stories where id=$1', [Number(req.params.id)])).rows[0];
    if (!s) return res.status(404).end();
    const m = /^data:(image\/[a-z+]+);base64,(.*)$/.exec(s.img);
    if (!m) return res.status(404).end();
    res.type(m[1]).set('Cache-Control', 'private,max-age=86400').send(Buffer.from(m[2], 'base64'));
  } catch (e) { res.status(500).end(); }
});

app.get('/api/gif/:id', async (req, res) => {
  try {
    const u = (await pool.query('select id from users where token=$1 and not banned', [String(req.query.t || '')])).rows[0];
    if (!u) return res.status(401).end();
    const s = (await pool.query('select img from gifs where id=$1', [Number(req.params.id)])).rows[0];
    if (!s) return res.status(404).end();
    const m = /^data:(image\/[a-z+]+);base64,(.*)$/.exec(s.img);
    if (!m) return res.status(404).end();
    res.type(m[1]).set('Cache-Control', 'private,max-age=604800').send(Buffer.from(m[2], 'base64'));
  } catch (e) { res.status(500).end(); }
});

app.post('/api/push', async (req, res) => {
  try {
    const u = (await pool.query('select id from users where token=$1', [String(req.body.token || '')])).rows[0];
    const sub = req.body.sub;
    if (!u || !sub || !sub.endpoint) return res.status(400).json({ error: 'bad' });
    await pool.query('insert into push_subs(endpoint,user_id,sub) values($1,$2,$3) on conflict(endpoint) do update set user_id=$2, sub=$3',
      [sub.endpoint, u.id, JSON.stringify(sub)]);
    res.json({ ok: true });
  } catch (e) { console.error(e); res.status(500).json({ error: 'Ошибка сервера' }); }
});

async function notify(m, senderName) {
  try {
    if (!m.g && m.t === m.f) return;
    let targets, payload;
    const body = m.stk ? m.stk + ' Стикер' : (m.text ? m.text.slice(0, 120) : '📷 Фото');
    if (m.g) {
      const g = (await pool.query('select name, members from groups where id=$1', [m.g])).rows[0];
      if (!g) return;
      targets = g.members.filter(i => i !== m.f);
      payload = JSON.stringify({ title: g.name, body: senderName + ': ' + body, k: 'g' + m.g });
    } else if (m.t === null) {
      targets = (await pool.query('select id from users where id<>$1', [m.f])).rows.map(r => r.id);
      payload = JSON.stringify({ title: 'Общий чат', body: senderName + ': ' + body, k: 'all' });
    } else {
      targets = [m.t];
      payload = JSON.stringify({ title: senderName, body, k: String(m.f) });
    }
    const pk = JSON.parse(payload).k;
    for (const uid of targets) {
      if ((await pool.query('select 1 from mutes where user_id=$1 and chat=$2', [uid, pk])).rows.length) continue;
      let online = false;
      for (const [ws, id] of clients) if (id === uid && ws.readyState === 1 && ws.vis) online = true;
      if (online) continue;
      const subs = (await pool.query('select endpoint, sub from push_subs where user_id=$1', [uid])).rows;
      for (const s of subs) {
        webpush.sendNotification(JSON.parse(s.sub), payload).catch(e => {
          if (e.statusCode === 404 || e.statusCode === 410) pool.query('delete from push_subs where endpoint=$1', [s.endpoint]).catch(() => {});
        });
      }
    }
  } catch (e) { console.error('notify', e.message); }
}

function pushOnline() {
  const ids = Array.from(new Set(Array.from(clients.entries()).filter(([w, id]) => w.readyState === 1 && !hidden.has(id)).map(([, id]) => id)));
  broadcast({ type: 'online', ids });
}
async function members(gid) { const r = await pool.query('select members from groups where id=$1', [gid]); return r.rows[0] ? r.rows[0].members : []; }
async function canSee(row, uid) { if (row.gid) return (await members(row.gid)).includes(uid); return row.to_id === null || row.from_id === uid || row.to_id === uid; }
async function aud(row) { if (row.gid) { const ms = await members(row.gid); return id => ms.includes(id); } return id => row.to_id === null || id === row.from_id || id === row.to_id; }
function sendTo(uid, obj) { const s = JSON.stringify(obj); for (const [ws, id] of clients) if (id === uid && ws.readyState === 1) ws.send(s); }
const VIS = `((to_id is null and gid is null) or from_id=$1 or to_id=$1 or gid in (select id from groups where $1=any(members)))`;

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 600 * 1024 });

wss.on('connection', async (ws, req) => {
  try {
    const token = new URL(req.url, 'http://x').searchParams.get('t') || '';
    const u = (await pool.query('select id, name, banned, admin, hide_online from users where token=$1', [token])).rows[0];
    if (!u) return ws.close(4001);
    if (u.banned) return ws.close(4003);
    clients.set(ws, u.id); ws.alive = true; ws.vis = true; ws.isAdmin = !!u.admin;
    ws.on('pong', () => { ws.alive = true; });
    ws.on('close', () => { clients.delete(ws); setTimeout(pushOnline, 300); });
    const users = (await pool.query('select id, name, avatar, bio from users order by id')).rows;
    const msgs = (await pool.query(
      `select * from (select id, from_id f, to_id t, gid g, text, img, ts, rx, ed, re, fw, pinned, stk from messages
        where ${VIS} order by ts desc limit 400) x order by ts`, [u.id])).rows;
    const reads = (await pool.query(`select user_id u, chat k, ts from reads where user_id<>$1 and (chat='all' or chat=$2 or chat in (select 'g'||id::text from groups where $1=any(members)))`, [u.id, String(u.id)])).rows;
    const groups = (await pool.query('select id, name, owner, members from groups where $1=any(members) order by id', [u.id])).rows;
    const pins = (await pool.query('select chat from pins where user_id=$1', [u.id])).rows.map(r => r.chat);
    const clr = {};
    (await pool.query('select chat, ts from cleared where user_id=$1', [u.id])).rows.forEach(r => { clr[r.chat] = r.ts; });
    const mutes = (await pool.query('select chat from mutes where user_id=$1', [u.id])).rows.map(r => r.chat);
    const stories = (await pool.query(`select s.id, s.user_id u, s.text, s.ts, coalesce((select array_agg(v.user_id) from story_views v where v.story_id=s.id), '{}') v from stories s where s.ts>$1 order by s.ts`, [Date.now() - 864e5])).rows;
    const gifs = (await pool.query('select id, user_id u, ts from gifs order by ts desc limit 80')).rows;
    const gk = (await pool.query("select v from kv where k='gifkey'")).rows[0];
    ws.send(JSON.stringify({ type: 'init', me: u.id, users, msgs, reads, groups, pins, clr, mutes, stories, gifs, gifkey: gk ? gk.v : '', prefs: { hide: !!u.hide_online, admin: !!u.admin } }));
    pushOnline();
    if (u.admin) pushAdmin();

    ws.on('message', async raw => {
      try {
        const d = JSON.parse(raw);
        if (d.type === 'vis') { ws.vis = !!d.v; return; }
        if (d.type === 'avatar') {
          const a = typeof d.img === 'string' && d.img.startsWith('data:image/') && d.img.length < 80000 ? d.img : null;
          if (!a) return;
          await pool.query('update users set avatar=$1 where id=$2', [a, u.id]);
          return broadcast({ type: 'user', u: await pubUser(u.id) });
        }
        if (d.type === 'profile') {
          const name = String(d.name === undefined ? u.name : d.name).trim().slice(0, 30), bio = String(d.bio || '').trim().slice(0, 140);
          if (!name) return;
          if (name !== u.name && (await pool.query('select 1 from users where lower(name)=lower($1) and id<>$2', [name, u.id])).rows.length)
            return ws.send(JSON.stringify({ type: 'err', msg: 'Такое имя уже занято' }));
          await pool.query('update users set name=$1, bio=$2 where id=$3', [name, bio, u.id]);
          u.name = name;
          return broadcast({ type: 'user', u: await pubUser(u.id) });
        }
        if (d.type === 'prefs') {
          const hide = !!d.hide;
          await pool.query('update users set hide_online=$1 where id=$2', [hide, u.id]);
          if (hide) hidden.add(u.id); else hidden.delete(u.id);
          return pushOnline();
        }
        if (d.type === 'mute') {
          const k = String(d.k);
          if (!/^(all|g?\d+)$/.test(k)) return;
          if (d.v) await pool.query('insert into mutes(user_id,chat) values($1,$2) on conflict do nothing', [u.id, k]);
          else await pool.query('delete from mutes where user_id=$1 and chat=$2', [u.id, k]);
          const list = (await pool.query('select chat from mutes where user_id=$1', [u.id])).rows.map(r => r.chat);
          return sendTo(u.id, { type: 'mutes', list });
        }
        if (d.type === 'story') {
          const img = typeof d.img === 'string' && d.img.startsWith('data:image/') && d.img.length < 450000 ? d.img : null;
          if (!img) return;
          const st = (await pool.query('select muted from users where id=$1', [u.id])).rows[0];
          if (st && st.muted) return ws.send(JSON.stringify({ type: 'err', msg: 'Администратор запретил вам публиковать' }));
          const text = String(d.text || '').trim().slice(0, 200), ts = Date.now();
          const r = await pool.query('insert into stories(user_id,img,text,ts) values($1,$2,$3,$4) returning id', [u.id, img, text, ts]);
          return broadcast({ type: 'story', s: { id: r.rows[0].id, u: u.id, text, ts, v: [] } });
        }
        if (d.type === 'sview') {
          const s = (await pool.query('select id, user_id from stories where id=$1', [Number(d.id)])).rows[0];
          if (!s || s.user_id === u.id) return;
          const ins = await pool.query('insert into story_views(story_id,user_id) values($1,$2) on conflict do nothing', [s.id, u.id]);
          if (ins.rowCount) sendTo(s.user_id, { type: 'sv', id: s.id, u: u.id });
          return;
        }
        if (d.type === 'sdel') {
          const s = (await pool.query('select id, user_id from stories where id=$1', [Number(d.id)])).rows[0];
          if (!s || (s.user_id !== u.id && !ws.isAdmin)) return;
          await pool.query('delete from story_views where story_id=$1', [s.id]);
          await pool.query('delete from stories where id=$1', [s.id]);
          return broadcast({ type: 'sgone', id: s.id });
        }
        if (d.type === 'adm') {
          if (!ws.isAdmin) return;
          const act = String(d.act), uid = Number(d.uid);
          if (act === 'clear_all') { await pool.query('delete from messages where gid is null and to_id is null'); return broadcast({ type: 'allcleared' }); }
          if (act === 'code') {
            const c = String(d.code || '').trim();
            if (c.length < 4) return ws.send(JSON.stringify({ type: 'err', msg: 'Код должен быть не короче 4 символов' }));
            await pool.query("insert into kv(k,v) values('code',$1) on conflict(k) do update set v=$1", [c]);
            return ws.send(JSON.stringify({ type: 'err', msg: 'Семейный код изменён' }));
          }
          if (act === 'gifkey') {
            const c = String(d.code || '').trim().slice(0, 200);
            await pool.query("insert into kv(k,v) values('gifkey',$1) on conflict(k) do update set v=$1", [c]);
            broadcast({ type: 'gifkey', key: c });
            return ws.send(JSON.stringify({ type: 'err', msg: c ? 'Ключ GIF сохранён' : 'Поиск GIF выключен' }));
          }
          const tg = (await pool.query('select id, admin from users where id=$1', [uid])).rows[0];
          if (!tg || tg.admin || tg.id === u.id) return ws.send(JSON.stringify({ type: 'err', msg: 'Это действие недоступно для администратора' }));
          if (act === 'ban' || act === 'unban') {
            await pool.query('update users set banned=$1 where id=$2', [act === 'ban', uid]);
            if (act === 'ban') { await pool.query('delete from push_subs where user_id=$1', [uid]); for (const [w, id] of clients) if (id === uid) w.close(4003); }
          } else if (act === 'mute' || act === 'unmute') {
            await pool.query('update users set muted=$1 where id=$2', [act === 'mute', uid]);
          } else if (act === 'kick') {
            for (const [w, id] of clients) if (id === uid) w.close(4001);
            await pool.query('delete from push_subs where user_id=$1', [uid]);
            await pool.query('delete from users where id=$1', [uid]);
            broadcast({ type: 'ugone', id: uid });
          }
          return pushAdmin();
        }
        if (d.type === 'typing') {
          const k = String(d.k);
          if (!/^(all|g?\d+)$/.test(k)) return;
          let allow, kk = k;
          if (k === 'all') allow = id => id !== u.id;
          else if (k[0] === 'g') { const ms = await members(Number(k.slice(1))); if (!ms.includes(u.id)) return; allow = id => id !== u.id && ms.includes(id); }
          else { if (Number(k) === u.id) return; allow = id => id === Number(k); kk = String(u.id); }
          return broadcast({ type: 'typing', u: u.id, k: kk }, allow);
        }
        if (d.type === 'gif_add') {
          const img = typeof d.img === 'string' && d.img.startsWith('data:image/gif') && d.img.length < 450000 ? d.img : null;
          if (!img) return ws.send(JSON.stringify({ type: 'err', msg: 'Нужен GIF до 330 КБ' }));
          const r = await pool.query('insert into gifs(user_id,img,ts) values($1,$2,$3) returning id', [u.id, img, Date.now()]);
          return broadcast({ type: 'gif', g: { id: r.rows[0].id, u: u.id, ts: Date.now() } });
        }
        if (d.type === 'gif_del') {
          const s = (await pool.query('select id, user_id from gifs where id=$1', [Number(d.id)])).rows[0];
          if (!s || (s.user_id !== u.id && !ws.isAdmin)) return;
          await pool.query('delete from gifs where id=$1', [s.id]);
          return broadcast({ type: 'gifgone', id: s.id });
        }
        if (d.type === 'read') {
          const k = String(d.k), ts = Number(d.ts);
          if (!(k === 'all' || /^g?\d+$/.test(k)) || !ts) return;
          await pool.query('insert into reads(user_id,chat,ts) values($1,$2,$3) on conflict(user_id,chat) do update set ts=greatest(reads.ts,excluded.ts)', [u.id, k, ts]);
          let allow;
          if (k === 'all') allow = id => id !== u.id;
          else if (k[0] === 'g') { const ms = await members(Number(k.slice(1))); if (!ms.includes(u.id)) return; allow = id => id !== u.id && ms.includes(id); }
          else allow = id => id === Number(k);
          return broadcast({ type: 'read', u: u.id, k, ts }, allow);
        }
        if (d.type === 'search') {
          const q = String(d.q || '').slice(0, 60).replace(/[\\%_]/g, '\\$&');
          if (!q.trim()) return;
          const rows = (await pool.query(
            `select id, from_id f, to_id t, gid g, text, ts from messages where text ilike $2 and ${VIS} order by ts desc limit 40`,
            [u.id, '%' + q + '%'])).rows;
          return ws.send(JSON.stringify({ type: 'sres', q: String(d.q).slice(0, 60), rows }));
        }
        if (d.type === 'pin') {
          const k = String(d.k);
          if (!/^(all|g?\d+)$/.test(k)) return;
          if (d.v) await pool.query('insert into pins(user_id,chat) values($1,$2) on conflict do nothing', [u.id, k]);
          else await pool.query('delete from pins where user_id=$1 and chat=$2', [u.id, k]);
          const list = (await pool.query('select chat from pins where user_id=$1', [u.id])).rows.map(r => r.chat);
          return sendTo(u.id, { type: 'pins', list });
        }
        if (d.type === 'clear') {
          const k = String(d.k);
          if (!/^(all|g?\d+)$/.test(k)) return;
          const ts = Date.now();
          await pool.query('insert into cleared(user_id,chat,ts) values($1,$2,$3) on conflict(user_id,chat) do update set ts=excluded.ts', [u.id, k, ts]);
          await pool.query('delete from pins where user_id=$1 and chat=$2', [u.id, k]);
          return sendTo(u.id, { type: 'clr', k, ts });
        }
        if (d.type === 'mkgroup') {
          const name = String(d.name || '').trim().slice(0, 40);
          const ids = Array.isArray(d.members) ? d.members.map(Number).filter(Number.isInteger) : [];
          if (!name) return;
          const ok = (await pool.query('select id from users where id = any($1::int[])', [ids])).rows.map(r => r.id);
          const ms = Array.from(new Set([u.id, ...ok]));
          const g = (await pool.query('insert into groups(name, owner, members) values($1,$2,$3) returning id, name, owner, members', [name, u.id, ms])).rows[0];
          return broadcast({ type: 'group', g }, id => ms.includes(id));
        }
        if (d.type === 'leave') {
          const g = (await pool.query('update groups set members=array_remove(members,$1) where id=$2 and $1=any(members) returning id, name, owner, members', [u.id, Number(d.gid)])).rows[0];
          if (!g) return;
          sendTo(u.id, { type: 'gone', gid: g.id });
          return broadcast({ type: 'group', g }, id => g.members.includes(id));
        }
        if (d.type === 'react' || d.type === 'edit' || d.type === 'del' || d.type === 'pinmsg') {
          const row = (await pool.query('select id, from_id, to_id, gid, text, rx from messages where id=$1', [Number(d.id)])).rows[0];
          if (!row || !(await canSee(row, u.id))) return;
          const au = await aud(row);
          if (d.type === 'pinmsg') {
            const cond = row.gid ? ['gid=$1', [row.gid]]
              : row.to_id === null ? ['(gid is null and to_id is null)', []]
              : ['(gid is null and ((from_id=$1 and to_id=$2) or (from_id=$2 and to_id=$1)))', [row.from_id, row.to_id]];
            const off = (await pool.query(`update messages set pinned=false where pinned and ${cond[0]} returning id`, cond[1])).rows.map(r => r.id);
            if (d.v) await pool.query('update messages set pinned=true where id=$1', [row.id]);
            return broadcast({ type: 'pm', off, on: d.v ? row.id : null }, au);
          }
          if (d.type === 'react') {
            if (!EMO.includes(d.e)) return;
            const rx = row.rx || {}, arr = rx[d.e] || [];
            const i = arr.indexOf(u.id);
            if (i >= 0) arr.splice(i, 1); else arr.push(u.id);
            if (arr.length) rx[d.e] = arr; else delete rx[d.e];
            await pool.query('update messages set rx=$1 where id=$2', [JSON.stringify(rx), row.id]);
            return broadcast({ type: 'upd', m: { id: row.id, rx } }, au);
          }
          if (row.from_id !== u.id) return;
          if (d.type === 'del') {
            await pool.query('delete from messages where id=$1', [row.id]);
            return broadcast({ type: 'del', id: row.id }, au);
          }
          const text = String(d.text || '').trim().slice(0, 2000);
          if (!text || !row.text) return;
          await pool.query('update messages set text=$1, ed=true where id=$2', [text, row.id]);
          return broadcast({ type: 'upd', m: { id: row.id, text, ed: true } }, au);
        }
        const mu = (await pool.query('select muted from users where id=$1', [u.id])).rows[0];
        if (mu && mu.muted) return ws.send(JSON.stringify({ type: 'err', msg: 'Администратор запретил вам писать' }));
        const text = String(d.text || '').slice(0, 2000);
        const img = typeof d.img === 'string' && d.img.startsWith('data:image/') && d.img.length < 450000 ? d.img : null;
        const g = d.g ? Number(d.g) : null;
        const re = d.re ? Number(d.re) : null, fw = d.fw ? String(d.fw).slice(0, 30) : null;
        if (re) { const rr = (await pool.query('select id, from_id, to_id, gid from messages where id=$1', [re])).rows[0]; if (!rr || !(await canSee(rr, u.id))) return; }
        const to = g || d.to === null || d.to === undefined ? null : Number(d.to);
        const stk = typeof d.stk === 'string' && d.stk.length > 0 && d.stk.length <= 16 ? d.stk : null;
        if (!text && !img && !stk) return;
        let gm = null;
        if (g) { gm = await members(g); if (!gm.includes(u.id)) return; }
        if (to !== null && !(await pool.query('select 1 from users where id=$1', [to])).rows.length) return;
        const ts = Date.now();
        const r = await pool.query('insert into messages(from_id,to_id,gid,text,img,ts,re,fw,stk) values($1,$2,$3,$4,$5,$6,$7,$8,$9) returning id', [u.id, to, g, text, img, ts, re, fw, stk]);
        const m = { id: r.rows[0].id, f: u.id, t: to, g, text, img, ts, rx: {}, ed: false, re, fw, pinned: false, stk };
        broadcast({ type: 'msg', m }, id => g ? gm.includes(id) : (to === null || id === u.id || id === to));
        notify(m, u.name);
      } catch (e) { console.error(e); }
    });
  } catch (e) { console.error(e); ws.close(); }
});

setInterval(() => {
  for (const ws of clients.keys()) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
}, 30000);

server.listen(process.env.PORT || 3000, () => console.log('listening, node', process.version));

async function init() {
  console.log('db: connecting and preparing tables...');
  await pool.query(`create table if not exists users(id serial primary key, name text not null, token text unique not null);
    create table if not exists messages(id serial primary key, from_id int not null, to_id int, text text, img text, ts bigint not null);
    create index if not exists messages_ts on messages(ts);
    alter table users add column if not exists avatar text;
    alter table messages add column if not exists rx jsonb default '{}'::jsonb;
    alter table messages add column if not exists ed boolean default false;
    create table if not exists reads(user_id int not null, chat text not null, ts bigint not null, primary key(user_id, chat));
    create table if not exists push_subs(endpoint text primary key, user_id int not null, sub text not null);
    alter table messages add column if not exists gid int;
    alter table messages add column if not exists re int;
    alter table messages add column if not exists fw text;
    alter table messages add column if not exists pinned boolean default false;
    create table if not exists groups(id serial primary key, name text not null, owner int not null, members int[] not null);
    create table if not exists pins(user_id int not null, chat text not null, primary key(user_id, chat));
    create table if not exists cleared(user_id int not null, chat text not null, ts bigint not null, primary key(user_id, chat));
    alter table users add column if not exists bio text not null default '';
    alter table users add column if not exists hide_online boolean not null default false;
    alter table users add column if not exists banned boolean not null default false;
    alter table users add column if not exists muted boolean not null default false;
    alter table users add column if not exists admin boolean not null default false;
    create table if not exists mutes(user_id int not null, chat text not null, primary key(user_id, chat));
    create table if not exists stories(id serial primary key, user_id int not null, img text not null, text text, ts bigint not null);
    create table if not exists story_views(story_id int not null, user_id int not null, primary key(story_id, user_id));
    alter table messages add column if not exists stk text;
    create table if not exists gifs(id serial primary key, user_id int not null, img text not null, ts bigint not null);
    create table if not exists kv(k text primary key, v text not null);`);
  if (process.env.ADMIN_NAME) await pool.query('update users set admin=true where lower(name)=lower($1)', [process.env.ADMIN_NAME]);
  await pool.query('update users set admin=true where id=(select min(id) from users) and not exists(select 1 from users where admin)');
  (await pool.query('select id from users where hide_online')).rows.forEach(r => hidden.add(r.id));
  setInterval(() => {
    const lim = Date.now() - 864e5;
    pool.query('delete from story_views where story_id in (select id from stories where ts<$1)', [lim]).then(() => pool.query('delete from stories where ts<$1', [lim])).catch(() => {});
  }, 3600000);
  let r = await pool.query("select v from kv where k='vapid'"), keys;
  if (r.rows.length) keys = JSON.parse(r.rows[0].v);
  else { keys = webpush.generateVAPIDKeys(); await pool.query("insert into kv(k,v) values('vapid',$1)", [JSON.stringify(keys)]); }
  VAPID_PUBLIC = keys.publicKey;
  webpush.setVapidDetails(process.env.RENDER_EXTERNAL_URL || 'mailto:admin@example.com', keys.publicKey, keys.privateKey);
  console.log('db: ready');
}
(function start() {
  init().catch(e => { console.error('init failed, retry in 5s:', e && e.message ? e.message : e); setTimeout(start, 5000); });
})();
