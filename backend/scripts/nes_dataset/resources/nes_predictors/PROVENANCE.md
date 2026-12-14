# Published CRM1-NES predictors: their matrices, and where they came from

These are the scoring matrices the two published NES predictors ship, copied unchanged. Only the
matrices are here - no program code - and `published_nes_predictors.py` reads them with its own Python
implementation of each paper's scoring rule.

## NESmapper (Kosugi et al. 2014)

    NES_profiles.txt          the activity-based profiles, as assayed
    NES_profiles_trained.txt  the same profiles after the authors optimised them on confirmed NESs
                              (the program's default; the one to quote as "NESmapper")

Four 20 x 14 matrices - class 1a/3, 1b, 1c, 2 - whose cells are relative nuclear export activities
(1-10) measured for mutants of a template NES in mammalian cells, so a cell says what that residue at
that position does to export, not how often it is seen.

From `NESmapper-1.1.tar.gz` at <https://sourceforge.net/projects/nesmapper/files/> (the archive
unpacks as `NESmapper-1.0/`), GPL-3, Shunichi Kosugi, Kazusa DNA Research Institute.
Paper: <https://doi.org/10.1371/journal.pcbi.1003841>

## Wregex (Prieto, Fullaondo and Rodriguez 2014 / 2016)

    NES-total.pssm       "Recommended": ValidNESs + DUBs + ligases, assay scores NOT used
    NES-total-phi.pssm   "Relaxed":     the same set, with the permissive Phi-only regex
    NESsential.pssm      "Wregex A":    the NESsential training set
    ValidNES-DUBs.pssm   "Wregex B":    ValidNESs + DUBs
    NES-no-score.pssm    "Wregex C":    DUBs + ligases, assay scores not used
    NES-score.pssm       "Wregex D":    DUBs + ligases, assay scores used as weights

One column per capturing group of that definition's regular expression (not per residue), holding
log10 of the weighted frequency of each amino acid in that group among the training matches. The
regular expression that goes with each file is in `published_nes_predictors.py` - a PSSM is meaningless
without it, since the columns ARE its groups.

From <https://github.com/akrogp/EhuBio/tree/master/Projects/java/Wregex/WebContent/resources/data>
(`motifs.xml` holds the regexes), GPL-3, Gorka Prieto, University of the Basque Country.
Papers: <https://doi.org/10.1093/bioinformatics/btu016>, <https://doi.org/10.1038/srep25869>

## NetNES 1.1 (la Cour et al. 2004) - absent, and why

Its neural-network and HMM weights were never published; the DTU server is out of commission and the
downloads are binaries for SunOS / IRIX / OSF1 under an academic licence. There is nothing to
reimplement from, so NetNES is not in the comparison.
