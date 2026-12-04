#!/usr/bin/env python3
"""Integer/rational oracle; no Rockstream imports. Output coefficient is signed.

Normalize each actual decimal operand to leading base-10000 digit and weight;
select PostgreSQL NUMERIC division scale from those leading digits, then round
an exact integer quotient half away from zero. This generates expectations, not
proof that a database can physically materialize these enormous supports.
"""
from fractions import Fraction

def lead(value):
    assert value >= 0
    if not value:
        return 0, 0
    w = 0
    while value >= 10000:
        value /= 10000
        w += 1
    while value < 1:
        value *= 10000
        w -= 1
    return w, value.numerator // value.denominator

def evaluate(n, d, input_scale):
    assert 0 < d < 2**255
    assert abs(n) <= d * (10**38 - 1)
    assert -1000 <= input_scale <= 1000
    actual_n = Fraction(abs(n), 10**input_scale) if input_scale >= 0 else Fraction(abs(n)*10**(-input_scale), 1)
    nw, nd = lead(actual_n)
    dw, dd = lead(Fraction(d))
    scale = min(1000, max(0, input_scale, 16 - 4*(nw - dw - int(nd <= dd))))
    numerator = abs(n)*10**(scale-input_scale)
    old_overflow = False
    running = 0
    for bit in map(int, bin(numerator)[2:]):
        trial = 2 * running + bit
        old_overflow |= trial > 2**255 - 1
        running = trial % d
    quotient, rem = divmod(numerator, d)
    assert rem == running
    if 2*rem >= d:
        quotient += 1
    return {'scale':scale,'coefficient':str(-quotient if n < 0 else quotient),'old_i256_double_overflow':old_overflow,'remainder_relation': 'tie' if 2*rem == d else ('below' if 2*rem < d else 'above')}

m = 2**255-1
p = 2**254
cases = [
 ('max_odd_low', (m-1)//2, m, 1000),
 ('max_odd_high', (m+1)//2, m, 1000),
 ('max_odd_negative_high', -(m+1)//2, m, 1000),
 ('max_even_tie_positive', (m-1)//2, m-1, 1000),
 ('max_even_tie_negative', -((m-1)//2), m-1, 1000),
 ('at_254_tie', p//2, p, 1000),
 ('above_254_zero', 0, p+1, 0),
 ('above_254_exact_integer', (p+1)*12345, p+1, 0),
 ('max_large_exact', m*(10**38-1), m, 0),
 ('max_large_exact_negative', -m*(10**38-1), m, 0),
 ('max_tiny_positive', 1, m, 1000),
 ('max_third_extreme_negative_scale', -(m//3), m, -1000),
 ('above_254_round_near_third', (p+73)//3, p+73, 2),
 ('wide_31_sevenths_scale2', (m*31)//7, m, 2),
 ('wide_negative_97_thirteenths_scale7', -(m*97//13), m, 7),
 ('wide_314159_2718_scale_minus17', ((p+57)*314159)//2718, p+57, -17),
 ('wide_987654321_123457_scale19', ((m-1)*987654321)//123457, m-1, 19),
]
for name,n,d,s in cases:
    result = evaluate(n, d, s)
    print('|'.join(map(str, (name, n, d, s, result['scale'], result['coefficient'], result['old_i256_double_overflow'], result['remainder_relation']))))
