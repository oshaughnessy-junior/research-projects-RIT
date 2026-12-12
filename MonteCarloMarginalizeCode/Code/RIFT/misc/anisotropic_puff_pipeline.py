"""Per-coordinate puff scales for pseudo_pipe --internal-puff-anisotropic.

The helper picks the mass pair (mc,eta; mc,delta_mc; mtot,delta_mc; mtot,q) from the
event, and pseudo_pipe may swap delta_mc for eta later.  The scales therefore have to be
read from the final puff line, not written as fixed names.
"""
import shlex

MASS_SCALE = 0.03125
ALIGNED_SPIN_SCALE = 0.0625
MASS_COORDINATES = ('mc', 'eta', 'delta_mc', 'mtot', 'q')
ALIGNED_SPIN_COORDINATES = ('s1z_bar', 's2z_bar')


def arguments(puff_args):
    """Return --puff-factor-parameter options for the coordinates puff_args puffs.

    The scales were measured with mc,eta; the other mass pairs reuse the mass scale.
    """
    tokens = shlex.split(puff_args.replace('--parameter=', '--parameter '))
    names = list(dict.fromkeys(b for a, b in zip(tokens, tokens[1:]) if a == '--parameter'))
    scales = [(n, MASS_SCALE) for n in names if n in MASS_COORDINATES]
    if not scales:
        raise ValueError('--internal-puff-anisotropic: the puff line has no mass coordinate '
                         '(--parameter one of {}): {}'.format(', '.join(MASS_COORDINATES), names))
    scales += [(n, ALIGNED_SPIN_SCALE) for n in names if n in ALIGNED_SPIN_COORDINATES]
    return ''.join(' --puff-factor-parameter {}:{}'.format(n, s) for n, s in scales) + ' '
